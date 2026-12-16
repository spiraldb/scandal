//! Addressed lookups and ordered key streams.
//!
//! Configure [RandomProbe::builder] or [SortedProbe::builder] and call
//! [RandomProbeBuilder::start] or [SortedProbeBuilder::start] once.
//! Both builders and direct open methods report binding errors immediately.
//! Direct opens use default execution settings.
//!
//! Both concrete probes accept input before the first step or after
//! returning NeedInput. A [RandomProbe] takes an owned [RandomProbeWave].
//! Its output keeps the mapping to the original requests even on misses.
//! A [SortedProbe] takes a borrowed slice of keys. On each input request,
//! [SortedProbe::earliest_run_cursor] returns the smallest run-local
//! [FileCursor::seek_row_hint]. It is not a table-wide position.
//! [SortedProbe::seek_key_hint] is a separate borrowed key bound.
//!
//! Signal end of input with the probe's finish_input method, then keep
//! stepping to drain buffered results, including a sorted anti-join tail.

pub use crate::probe::{
    CompositeKey, FileCursor, KeyEncode, KeySchema, MatchMode, ProbeCache, ProbeKey, RandomProbe,
    RandomProbeBatch, RandomProbeBuilder, RandomProbeProgress, RandomProbeState, RandomProbeStats,
    RandomProbeWave, RowAddress, SortedProbe, SortedProbeBuilder, SortedProbeOrderMode,
    SortedProbeProgress, SortedProbeState, SortedProbeStats,
};
