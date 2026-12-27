//! Compact a scan handoff before keeping it. A single view into a text
//! page can otherwise hold the entire page until the consumer catches up.
use super::*;
use arrow_array::{Array, StringArray, StringViewArray, cast::AsArray};
use arrow_schema::{DataType, Schema};
use arrow_select::interleave::interleave_record_batch;
use vortex_array::ExecutionCtx;
use vortex_arrow::{ArrowExportOptions, CompactBuffers, ExecuteArrowExt};
use vortex_session::VortexSession;

pub(super) struct Part {
    rows: RowSet,
    values: RecordBatch,
}

impl Part {
    pub fn new(batch: crate::scan::Batch, session: &VortexSession) -> VortexResult<Self> {
        let mut ctx = ExecutionCtx::new(session.clone());
        let opts = ArrowExportOptions::default().with(CompactBuffers(false));
        let array = batch.array.execute_arrow_with_options(None, &opts, &mut ctx)?;
        let mut values = RecordBatch::from(array.as_struct().clone());
        if values.columns().iter().any(|a| a.data_type() == &DataType::Utf8View) {
            let mut fields = values.schema().fields().to_vec();
            let mut cols = values.columns().to_vec();
            for (field, col) in fields.iter_mut().zip(&mut cols) {
                if let Some(view) = col.as_any().downcast_ref::<StringViewArray>() {
                    *col = Arc::new(StringArray::from_iter(view.iter()));
                    *field = Arc::new(field.as_ref().clone().with_data_type(DataType::Utf8));
                }
            }
            values = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)
                .map_err(|e| vortex_err!("compact gather: {e}"))?;
        }
        Ok(Self { rows: batch.rows, values })
    }
}

pub(super) struct Ready {
    values: Vec<RecordBatch>,
    indices: Vec<(usize, usize)>,
    cursor: usize,
    pub width: usize,
    _held: Charge,
    bank: Arc<Memory>,
}

impl Ready {
    pub fn new(w: &Window, bank: &Arc<Memory>) -> VortexResult<Self> {
        let mut parts = std::mem::take(&mut *w.parts.lock());
        parts.sort_unstable_by_key(|p| p.rows.bounds().map(|b| b.start));
        let mut indices = vec![(0, 0); w.order.len()];
        let mut p = 0;
        let mut bytes = 0;
        let mut values = Vec::with_capacity(parts.len());
        for (index, part) in parts.into_iter().enumerate() {
            let mut row = 0;
            part.rows.visit_runs(|run| {
                for id in run {
                    while p < w.order.len() && w.order[p].0 == id {
                        indices[w.order[p].1] = (index, row);
                        p += 1;
                    }
                    row += 1;
                }
            });
            vortex_ensure!(row == part.values.num_rows(), "gather requires row-preserving output");
            bytes += part.values.get_array_memory_size();
            values.push(part.values);
        }
        vortex_ensure!(p == w.order.len(), "requested position absent from scan");
        let held = w.credit.lock().split(bytes + size_of_val(indices.as_slice()));
        Ok(Self {
            values, indices, cursor: 0, width: bytes.div_ceil(p), _held: held, bank: bank.clone(),
        })
    }

    pub fn next(&mut self, n: usize, skip: bool) -> VortexResult<Option<(RecordBatch, Charge)>> {
        let start = self.cursor;
        self.cursor += n;
        if skip {
            return Ok(None);
        }
        let sources = self.values.iter().collect::<Vec<_>>();
        let output = interleave_record_batch(&sources, &self.indices[start..self.cursor])
            .map_err(|e| vortex_err!("gather: {e}"))?;
        let credit = self.bank.empty().split(output.get_array_memory_size());
        Ok(Some((output, credit)))
    }
}
