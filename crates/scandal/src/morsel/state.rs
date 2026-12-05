//! Explicit state-machine enums for `MorselRunner` and `ListPack`.

use crate::budget::SegmentPermit;
use crate::plan::RowSet;

/// Execution phase of a single morsel inside `MorselRunner`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MorselState {
    /// Initial state: check 0-I/O summary, `Evidence`, and `DynamicFilter` generation.
    Init { live_rows: RowSet },
    /// Evaluating or fetching `DeleteSource` mask.
    CheckDeletes { live_rows: RowSet },
    /// Attempting 0-I/O `EvidenceSource::eval_aggregate` fast path.
    TryZoneAgg { live_rows: RowSet },
    /// Staging and awaiting `ReadBatch` (`Fetch` + `Announce`) for next conjunct or projection.
    AwaitIo {
        live_rows: RowSet,
        conjunct_idx: usize,
    },
    /// Evaluating decoded arrays via `CanonicalSlots` and `ColumnCache`.
    Eval {
        live_rows: RowSet,
        conjunct_idx: usize,
    },
    /// Sinking surviving rows through `Chunking` or `AggAccumulator`.
    Sink { live_rows: RowSet },
    /// Morsel completed.
    Done,
}

/// Execution phase of `ListPack` (`Plan::Nested`), ensuring offsets permit is dropped before `NeedElements`.
#[derive(Debug)]
pub enum ListReadState {
    /// Need to read parent list offsets for `parent_rows`, holding `offsets_permit`.
    NeedOffsets {
        parent_rows: RowSet,
        offsets_permit: Option<SegmentPermit>,
    },
    /// Offsets decoded and permit dropped; need to read element range `elem_rows`.
    NeedElements {
        parent_rows: RowSet,
        elem_rows: RowSet,
    },
    /// Elements decoded and ready to assemble into `ListArray`.
    Done,
}

/// List fanout regime ($f = N_{\text{elem}} / N_{\text{parent}}$) for zero-I/O scheduling.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum ListRegime {
    /// $f \le 8$: 1-RTT prefetch + `Bitmap`.
    Small,
    /// $8 < f \le 10{,}000$ (e.g. StatPopGen): element-budgeted ~512K-elem parent morsels + strict 2-RTT + `Runs`.
    Large,
    /// $f > 10{,}000$: 1 parent row + sub-chunk stream.
    Giant,
}

impl ListRegime {
    /// Classifies list fanout $f = N_{\text{elem}} / N_{\text{parent}}$.
    #[must_use]
    pub fn classify(total_elems: u64, total_parents: u64) -> Self {
        if total_parents == 0 {
            return Self::Small;
        }
        let fanout = total_elems / total_parents;
        if fanout <= 8 {
            Self::Small
        } else if fanout <= 10_000 {
            Self::Large
        } else {
            Self::Giant
        }
    }
}
