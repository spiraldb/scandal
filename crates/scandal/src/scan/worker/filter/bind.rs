//! Resume an issued predicate using its original physical binding.
use super::*;

pub(in crate::scan::worker) struct Prepared {
    pub(super) execution: MorselExecution,
    pub(super) order: Vec<usize>,
    pub(super) step: usize,
    pub(super) active_rows: RowSet,
    pub(super) buffers: ReadBuffers,
    pub(super) exact: Exact,
}

impl ScanWorker {
    pub(in crate::scan::worker) fn queue_bound_filter(
        &mut self,
        execution: MorselExecution,
        order: Vec<usize>,
        step: usize,
        active_rows: RowSet,
        buffers: ReadBuffers,
        binding: BoundFields,
    ) -> VortexResult<()> {
        let BoundFields {
            eval_rows,
            is_partial,
            is_struct_root,
            root_validity_plan,
            filter_fields,
            col_needs_full,
            use_full_span,
            filter_req_bytes,
            lists,
        } = binding;
        let c_idx = order[step];
        let operation = if lists {
            MorselOperation::ResolveFilterLists {
                order,
                step,
                active_rows,
                eval_rows,
                is_partial,
                root_validity_plan,
                filter_fields,
                col_needs_full,
            }
        } else {
            let kv_store_meta = self.build_filter_bitmap_store_meta(
                &execution,
                c_idx,
                &eval_rows,
                is_partial,
                filter_req_bytes,
            );
            MorselOperation::FilterStep {
                order,
                step,
                active_rows,
                eval_rows,
                is_partial,
                is_struct_root,
                root_validity_plan,
                filter_fields,
                col_needs_full,
                use_full_span,
                kv_store_meta,
            }
        };
        self.queue_decode(execution, buffers, operation);
        Ok(())
    }
}
