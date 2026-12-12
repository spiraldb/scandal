//! Key bytes shared by chunks probing the same sorted wave.

use std::ops::Range;

use bytes::Bytes;
use smallvec::SmallVec;
use vortex_array::dtype::DType;
use vortex_error::VortexResult;

use crate::kernel::{KeyRun, ProbeKey};

/// Each physical type can require a different conversion. A probe for i64
/// keys on an i32 column, for example, drops unrepresentable values.
pub(super) struct WaveKeys<'a, K> {
    wave: &'a [KeyRun<K>],
    encodings: SmallVec<[(DType, Encoding); 1]>,
}

impl<'a, K: ProbeKey> WaveKeys<'a, K> {
    pub(super) fn new(wave: &'a [KeyRun<K>]) -> Self {
        Self {
            wave,
            encodings: SmallVec::new(),
        }
    }

    pub(super) fn encode(
        &mut self,
        range: Range<usize>,
        dtype: &DType,
    ) -> VortexResult<(Bytes, usize)> {
        let index = match self.encodings.iter().position(|(dt, _)| dt == dtype) {
            Some(idx) => idx,
            None => {
                self.encodings.push((dtype.clone(), Encoding::default()));
                self.encodings.len() - 1
            }
        };
        self.encodings[index].1.slice(self.wave, range, dtype)
    }
}

#[derive(Default)]
struct Encoding {
    bytes: Bytes,
    last: Range<usize>,
    count: usize,
    // (byte offset, number of representable keys) before each wave key.
    positions: Vec<(usize, usize)>,
}

impl Encoding {
    fn slice<K: ProbeKey>(
        &mut self,
        wave: &[KeyRun<K>],
        range: Range<usize>,
        dtype: &DType,
    ) -> VortexResult<(Bytes, usize)> {
        if self.positions.is_empty() {
            // An unindexed file typically asks for exactly the same keys
            // in every chunk. Disjoint zones ask once for each subrange.
            if range == self.last {
                return Ok((self.bytes.clone(), self.count));
            }
            if range.start >= self.last.end {
                let mut bytes = Vec::with_capacity(range.len() * 8);
                self.count = K::encode_batch(
                    wave[range.clone()].iter().map(|k| &k.key),
                    dtype,
                    &mut bytes,
                )?;
                self.last = range;
                self.bytes = Bytes::from(bytes);
                return Ok((self.bytes.clone(), self.count));
            }
            // Index on the first overlap or rewind. Even a one-key overlap
            // can contain almost all bytes of a variable-width wave.
            let mut bytes = Vec::with_capacity(wave.len() * 8);
            self.positions.reserve(wave.len() + 1);
            self.positions.push((0, 0));
            let mut count = 0;
            for key in wave {
                count += K::encode_batch(std::iter::once(&key.key), dtype, &mut bytes)?;
                self.positions.push((bytes.len(), count));
            }
            self.bytes = Bytes::from(bytes);
        }
        let (begin, skipped) = self.positions[range.start];
        let (end, through) = self.positions[range.end];
        Ok((self.bytes.slice(begin..end), through - skipped))
    }
}

#[cfg(test)]
mod tests {
    use vortex_array::dtype::{DType, Nullability, PType};
    use vortex_error::VortexResult;

    use super::{KeyRun, WaveKeys};

    #[test]
    fn overlapping_a_single_large_key_indexes_the_wave_once() -> VortexResult<()> {
        let wave = (0..1024)
            .map(|i| KeyRun {
                key: if i == 0 {
                    "a".repeat(256 * 1024)
                } else {
                    format!("b{i:04}")
                },
                probe_start: i,
                probe_count: 1,
            })
            .collect::<Vec<_>>();
        let mut keys = WaveKeys::new(&wave);
        let dtype = DType::Utf8(Nullability::NonNullable);
        let (first, _) = keys.encode(0..1, &dtype)?;
        let (shared, _) = keys.encode(0..2, &dtype)?;
        for end in 1..=32 {
            let (bytes, count) = keys.encode(0..end, &dtype)?;
            assert_eq!(count, end);
            assert_eq!(bytes.as_ptr(), shared.as_ptr());
            assert!(bytes.starts_with(&first));
        }
        Ok(())
    }

    #[test]
    fn overlapping_windows_share_bytes_and_drop_out_of_domain_keys() -> VortexResult<()> {
        let wave = (-512_i64..512)
            .enumerate()
            .map(|(i, key)| KeyRun {
                key,
                probe_start: i as u64,
                probe_count: 1,
            })
            .collect::<Vec<_>>();
        let mut keys = WaveKeys::new(&wave);
        let narrow = DType::Primitive(PType::I8, Nullability::NonNullable);
        let wide = DType::Primitive(PType::I64, Nullability::NonNullable);
        let (all, _) = keys.encode(0..wave.len(), &narrow)?;
        let (same, _) = keys.encode(0..wave.len(), &narrow)?;
        assert_eq!(all.as_ptr(), same.as_ptr());
        let (indexed, _) = keys.encode(1..wave.len(), &narrow)?;
        for begin in 0..wave.len() {
            let (bytes, count) = keys.encode(begin..wave.len(), &narrow)?;
            let _ = keys.encode(begin..wave.len(), &wide)?;
            let expected: Vec<_> = wave[begin..]
                .iter()
                .filter_map(|k| i8::try_from(k.key).ok())
                .flat_map(i8::to_le_bytes)
                .collect();
            assert_eq!(count, expected.len());
            assert_eq!(bytes.as_ref(), expected);
            if count > 0 {
                assert_eq!(bytes.as_ptr(), indexed[indexed.len() - count..].as_ptr());
            }
        }
        Ok(())
    }
}
