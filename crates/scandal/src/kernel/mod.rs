//! Pure synchronous zero-I/O execution kernels (`AGENTS.md` #5).
//!
//! Contains all selection-set algebra (`RowSet`), per-conjunct pruning `Evidence` + lock-free
//! `DynamicFilter`, cache-line-aligned single-`AtomicU64` Bisect-on-Steal `Cursor`, bidirectional
//! aligned range `Coalescer`, exponential `ZoneGallop`, compressed sorted probes (`CompressedProbe`),
//! cross-batch RLE `KeyRunEncoder`, and $K$-way tournament `LoserTree`.
//!
//! Zero naked `pub fn`s; zero internal traits; zero syscalls or clocks.

pub mod coalesce;
pub mod cursor;
pub mod evidence;
pub mod gallop;
pub mod key_runs;
pub mod loser_tree;
pub mod probe;
pub mod row_set;

pub use coalesce::{CoalesceCandidate, CoalesceConfig, CoalescedRead, Coalescer};
pub use cursor::Cursor;
pub use evidence::{ConjunctEvidence, DynamicFilter, Evidence, FilterSnapshot};
pub use gallop::{ZoneGallop, ZoneKeySpan};
pub use key_runs::{KeyRun, KeyRunEncoder};
pub use loser_tree::{LoserTree, MergeOutput, MergePolicy};
pub use probe::{
    AlpExponents, AlpF64Chunk, CompressedProbe, ForI64Chunk, FsstChunk, FsstSymbolTable,
    NullsOrder, SortDirection, SortOrder, SortedNullSpan,
};
pub use row_set::RowSet;
