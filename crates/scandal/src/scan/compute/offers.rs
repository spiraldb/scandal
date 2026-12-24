//! A read continuation and the optional inputs the same physical traversal
//! can offer. Only the worker admits these against live capacity.
use super::{
    BoundFilterInputs, CachedDictFilter, ComputeSnapshot, DictionaryInput, FilterCursor,
    InputReads, MorselExecution, ProjectResume, ReadCandidate, ReadGoal, ResultCacheCandidate,
    masks_for_plan,
};
use crate::io::{IoRequest, ReadDependencies};
use crate::plan::{Plan, ReadBuffers, RowSet};
use crate::scan::planner::fields::FieldDemand;
use std::sync::Arc;
use vortex_array::dtype::DType;

#[derive(Debug)]
pub(in crate::scan) enum FilterContinuation {
    Fields {
        binding: Box<BoundFilterInputs>,
        cursor: FilterCursor,
    },
    DictValues {
        cursor: FilterCursor,
        dictionary: DictionaryInput,
        revisit: bool,
    },
    DictCodes {
        cursor: FilterCursor,
        dictionary: DictionaryInput,
        cached: CachedDictFilter,
        kv_store_meta: Option<ResultCacheCandidate>,
        revisit: bool,
    },
}

#[derive(Debug)]
pub(in crate::scan) enum MorselContinuation {
    Filter(FilterContinuation),
    DistinctDictValues {
        values_plan: Arc<Plan>,
        key_dtype: DType,
        revisit: bool,
    },
    UnnestOffsets {
        target: crate::scan::unnest::UnnestListTarget,
        revisit: bool,
    },
    UnnestElemFilter {
        target: crate::scan::unnest::UnnestListTarget,
        offsets_plan: crate::scan::unnest::UnnestOffsetsPlan,
        rem_offsets: Option<Box<crate::scan::unnest::UnnestOffsetsPlan>>,
        elem_rows: RowSet,
    },
    UnnestProject {
        target: crate::scan::unnest::UnnestListTarget,
        final_plan: crate::scan::unnest::UnnestFinalPlan,
        revisit: bool,
    },
    Project(ProjectResume),
}

pub(in crate::scan) struct Fusion {
    pub(in crate::scan) row_sel_ppm: u64,
    pub(in crate::scan) step_sel_ppm: u64,
    pub(in crate::scan) ewma_warm: bool,
}

pub(in crate::scan) struct Admission {
    pub(in crate::scan) resume: FilterContinuation,
    pub(in crate::scan) reads: ReadDependencies,
    pub(in crate::scan) fusion: Option<Fusion>,
    pub(in crate::scan) hint_codes: bool,
    pub(in crate::scan) hint_payload: bool,
}

pub(in crate::scan) struct Offers {
    pub(in crate::scan) staged: bool,
    pub(in crate::scan) filters: Vec<IoRequest>,
    pub(in crate::scan) codes: Vec<IoRequest>,
    pub(in crate::scan) payload: Vec<IoRequest>,
    pub(in crate::scan) candidates: Vec<ReadCandidate>,
}

impl FilterContinuation {
    pub(in crate::scan) fn filter_cursor(&self) -> &FilterCursor {
        match self {
            Self::Fields { cursor, .. }
            | Self::DictValues { cursor, .. }
            | Self::DictCodes { cursor, .. } => cursor,
        }
    }
}

impl Admission {
    pub(in crate::scan) fn collect(
        &self,
        execution: &MorselExecution,
        snapshot: &ComputeSnapshot,
        buffers: &ReadBuffers,
        speculate_lists: bool,
    ) -> Offers {
        let cursor = self.resume.filter_cursor();
        let active_rows = &execution.morsel.live_rows;
        let dict_codes = match &self.resume {
            FilterContinuation::DictValues { dictionary, .. } => {
                Some((&dictionary.codes_plan, &dictionary.ancestor_validities))
            }
            _ => None,
        };
        let fuse = self.fusion.is_some();
        let hint_codes = self.hint_codes;
        let hint_payload = self.hint_payload;
        // A staged input keeps payload (including list previews) and dictionary
        // codes on their normal path. Independent filter reads can still overlap
        // this step, but only for rows on which each predicate remains unresolved.
        let plan = &execution.morsel.plan;
        let program = &snapshot.bindings.program;
        let decode_cols = &FieldDemand::payload(program, &execution.morsel);
        let decode_masks = masks_for_plan(plan, decode_cols);
        let mut staged = !fuse || ReadGoal::Collect.needs_stage(plan, &decode_masks);
        let mut extra_filter_raw = Vec::new();
        for &next_c in cursor.remaining()[1..].iter().take_while(|_| fuse) {
            let scope = snapshot
                .residuals(&execution.satisfaction_by_slot)
                .outstanding(next_c, active_rows);
            if scope.is_empty() {
                continue;
            }
            let masks = masks_for_plan(plan, &program.conjuncts[next_c].filter_cols);
            if ReadGoal::Decode.needs_stage(plan, &masks) {
                staged = true;
                continue;
            }
            ReadDependencies::collect_optional(&mut extra_filter_raw, |out| {
                execution.collect_reads_with_masks(
                    program,
                    plan,
                    &scope,
                    &masks,
                    true,
                    &mut InputReads::new(buffers, out),
                )
            });
        }
        let mut codes = Vec::new();
        if (!staged || hint_codes)
            && let Some((codes_plan, ancestor_validities)) = dict_codes
        {
            let scope = snapshot
                .residuals(&execution.satisfaction_by_slot)
                .outstanding(cursor.current(), active_rows);
            ReadDependencies::collect_optional(&mut codes, |out| {
                execution.collect_dictionary_codes(
                    program,
                    codes_plan,
                    ancestor_validities,
                    &scope,
                    &mut InputReads::new(buffers, out),
                )
            });
        }

        let mut extra_payload_raw = Vec::new();
        let mut candidates = Vec::new();
        if (!staged || hint_payload) && !decode_cols.is_empty() {
            let mut payload = InputReads::new(buffers, &mut extra_payload_raw);
            if !staged && speculate_lists {
                payload.candidates = Some(&mut candidates);
            }
            if execution
                .collect_reads_with_masks(
                    program,
                    plan,
                    active_rows,
                    &decode_masks,
                    true,
                    &mut payload,
                )
                .is_err()
            {
                extra_payload_raw.clear();
                candidates.clear();
            }
            if !staged && speculate_lists {
                ReadDependencies::collect_optional(&mut candidates, |out| {
                    execution.collect_speculative_list_candidates(
                        program,
                        &execution.morsel.plan,
                        active_rows,
                        decode_cols,
                        out,
                    )
                });
            }
        }

        Offers {
            staged,
            filters: extra_filter_raw,
            payload: extra_payload_raw,
            candidates,
            codes,
        }
    }
}
