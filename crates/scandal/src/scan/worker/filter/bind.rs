//! Resume an issued predicate using its original physical binding.
use super::{BoundFilterInputs, FilterCursor};
use crate::plan::ReadBuffers;
use crate::scan::compute::{MorselExecution, MorselOperation};
use crate::scan::worker::ScanWorker;
use vortex_error::VortexResult;

impl ScanWorker {
    pub(in crate::scan::worker) fn queue_bound_filter(
        &mut self,
        execution: MorselExecution,
        cursor: FilterCursor,
        buffers: ReadBuffers,
        binding: BoundFilterInputs,
    ) -> VortexResult<()> {
        let operation = if binding.lists || binding.revisit {
            MorselOperation::ResolveFilterLists { cursor, binding }
        } else {
            let kv_store_meta = self.build_filter_bitmap_store_meta(
                &execution,
                cursor.current(),
                &binding.eval_rows,
                binding.is_partial(),
                binding.filter_req_bytes,
            );
            MorselOperation::FilterStep {
                cursor,
                binding,
                kv_store_meta,
            }
        };
        self.queue_decode(execution, buffers, operation);
        Ok(())
    }
}
