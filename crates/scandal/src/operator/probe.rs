//! Addressed lookups and ordered key streams.
//!
//! Both concrete probes accept input before the first step or after
//! returning NeedInput. A [RandomProbe] takes an owned [RandomProbeWave].
//! Its output keeps the mapping to the original requests even on misses.
//! A [SortedProbe] takes a borrowed slice of keys. On each input request,
//! inspect [FileCursor::seek_row_hint] for the current physical position.
//! [SortedProbe::seek_key_hint] is a separate borrowed key bound.
//!
//! Signal end of input with the probe's finish_input method, then keep
//! stepping to drain buffered results, including a sorted anti-join tail.

pub use crate::probe::sorted::{KeySpanReadPlan, KeySpanRequest, ZoneKeySpans};
pub use crate::probe::{
    CompositeKey, FileCursor, KeyEncode, KeySchema, KeyStream, MatchMode, ProbeCache, ProbeKey,
    RandomProbe, RandomProbeBatch, RandomProbeProgress, RandomProbeState, RandomProbeStats,
    RandomProbeWave, RowAddress, SortedChunkPlan, SortedFileState, SortedProbe,
    SortedProbeOrderMode, SortedProbeProgress, SortedProbeState, SortedProbeStats,
};
