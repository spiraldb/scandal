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
    _held: Charge,
}

impl Part {
    pub fn new(batch: crate::scan::Batch, session: &VortexSession, credit: &Mutex<Charge>) -> VortexResult<Self> {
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
        let held = credit.lock().split(values.get_array_memory_size());
        Ok(Self { rows: batch.rows, values, _held: held })
    }
}

pub(super) struct Ready {
    parts: Vec<Part>,
    indices: Vec<(usize, usize)>,
    cursor: usize,
    pub width: usize,
    _held: Charge,
    pub reserved: usize,
}

impl Ready {
    pub fn new(w: &Window) -> VortexResult<Self> {
        let mut parts = std::mem::take(&mut *w.parts.lock());
        parts.sort_unstable_by_key(|p| p.rows.bounds().map(|b| b.start));
        let mut indices = vec![(0, 0); w.order.len()];
        let mut p = 0;
        let mut bytes = 0;
        for (index, part) in parts.iter().enumerate() {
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
        }
        vortex_ensure!(p == w.order.len(), "requested position absent from scan");
        let map = size_of_val(indices.as_slice());
        let held = w.credit.lock().split(map);
        Ok(Self {
            parts, indices, cursor: 0, width: bytes.div_ceil(p), _held: held, reserved: bytes + map,
        })
    }

    pub fn next(&mut self, n: usize, mut credit: Charge) -> VortexResult<(RecordBatch, Charge)> {
        let sources = self.parts.iter().map(|p| &p.values).collect::<Vec<_>>();
        let output = interleave_record_batch(&sources, &self.indices[self.cursor..self.cursor + n])
            .map_err(|e| vortex_err!("gather: {e}"))?;
        self.cursor += n;
        let held = credit.split(output.get_array_memory_size());
        Ok((output, held))
    }

    pub fn skip(&mut self, n: usize) {
        self.cursor += n;
    }
}
