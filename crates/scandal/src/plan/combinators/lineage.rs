//! Apply file defaults in the original physical coordinates of a field source.
use std::sync::Arc;

use vortex_array::arrays::PrimitiveArray;
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, PType};
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_session::VortexSession;

use super::{ConstantLeaf, FileDefault, RemapFieldSource, RowIdLeaf};
use crate::io::IoRequest;
use crate::plan::{
    DecodeContext, FieldOrdinal, LeafNode, Plan, ProjectionReads, ReadBuffers, RowSet,
};

impl RemapFieldSource {
    pub(super) fn file_default(
        &self,
        source: Option<FieldOrdinal>,
        default: FileDefault,
        dtype: DType,
    ) -> VortexResult<Arc<Plan>> {
        if !matches!(dtype, DType::Primitive(PType::I64, _)) {
            vortex_bail!("file default requires an Int64 target");
        }
        let fallback = match default {
            FileDefault::RowId(base) => {
                let base = self
                    .physical_fields
                    .file_row_offset()
                    .and_then(|pos| pos.checked_add(base))
                    .ok_or_else(|| vortex_err!("missing or overflowing file row offset"))?;
                if base
                    .checked_add(self.row_count.saturating_sub(1))
                    .is_none_or(|last| last > i64::MAX as u64)
                {
                    vortex_bail!("file row ID exceeds Int64");
                }
                if source.is_none() {
                    return Ok(RowIdLeaf::with_dtype(base, self.row_count, dtype)?.into_plan());
                }
                FileDefault::RowId(base)
            }
            FileDefault::Constant(value) => {
                if source.is_none() {
                    return Ok(ConstantLeaf::new(
                        Scalar::from(value).cast(&dtype)?,
                        self.row_count,
                    )
                    .into_plan());
                }
                default
            }
        };
        let input = self
            .physical_fields
            .flat_field_leaf(source.ok_or_else(|| vortex_err!("missing stored field"))?)?
            .ok_or_else(|| vortex_err!("file defaults require a flat field leaf"))?;
        if !matches!(input.dtype(), DType::Primitive(PType::I64, _))
            || self.row_count != input.row_count()
        {
            vortex_bail!("invalid physical field for Int64 file default");
        }
        Ok(Arc::new(Plan::Leaf(Arc::new(FillNulls {
            input,
            dtype,
            fallback,
        }))))
    }
}

/// Dictionary codes cannot be filled independently of their values. Decode the flat
/// column only for requested rows, preserving every non-null stored value.
#[derive(Debug)]
struct FillNulls {
    input: Arc<dyn LeafNode>,
    dtype: DType,
    fallback: FileDefault,
}

impl LeafNode for FillNulls {
    fn row_count(&self) -> u64 {
        self.input.row_count()
    }
    fn dtype(&self) -> &DType {
        &self.dtype
    }
    fn has_fixed_inputs(&self) -> bool {
        self.input.has_fixed_inputs()
    }
    fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
        self.input.reads(rows, out)
    }
    fn scan_reads(&self, rows: &RowSet, buffers: &ReadBuffers, out: &mut Vec<IoRequest>) {
        self.input.scan_reads(rows, buffers, out)
    }
    fn projection_reads(
        &self,
        rows: &RowSet,
        buffers: &ReadBuffers,
        out: &mut Vec<IoRequest>,
    ) -> ProjectionReads {
        self.input.projection_reads(rows, buffers, out)
    }
    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        cx: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        let array = self.input.decode(rows, bufs, cx)?;
        if u64::try_from(array.len()).ok() != Some(rows.len()) {
            vortex_bail!("flat field returned the wrong number of rows");
        }
        let mut ctx = ExecutionCtx::new(VortexSession::empty());
        let valid = array.validity()?.execute_mask(array.len(), &mut ctx)?;
        if valid.all_true() {
            return array.cast(self.dtype.clone());
        }
        let values = array.execute::<PrimitiveArray>(&mut ctx)?;
        let mut output = values.as_slice::<i64>().to_vec();
        let mut index = 0;
        rows.visit_runs(|run| {
            for pos in run {
                if !valid.value(index) {
                    output[index] = match self.fallback {
                        FileDefault::RowId(base) => (base + pos).cast_signed(),
                        FileDefault::Constant(value) => value,
                    };
                }
                index += 1;
            }
        });
        PrimitiveArray::from_iter(output)
            .into_array()
            .cast(self.dtype.clone())
    }
}
