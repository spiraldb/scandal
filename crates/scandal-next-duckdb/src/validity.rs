//! The values and the validity of a data segment as plans of their own.
//!
//! DuckDB stores validity in segments and blocks of its own. A column of a fixed width that may be
//! null is, for each data segment, its values under a validity: whoever asks only whether a row is
//! null reads only the validity's blocks, and none where the statistics say there is no null.
//! Strings keep their validity in the leaf: a dictionary segment marks nulls in its codes.

use std::sync::Arc;

use scandal_duckdb_format::catalog::DuckDbColumnDef;
use scandal_duckdb_format::codec::primitive::PrimitiveDecoder;
use scandal_duckdb_format::codec::validity::{DecodedValidity, ValidityDecoder};
use scandal_next::plan::{Bound, Codec, ColumnPlan as Plan, Opening, Run, Step};
use vortex_array::dtype::{DType, Nullability};
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::{VortexResult, vortex_err};

use crate::column::{Blocks, Column, Payloads, Segment};

/// One half of a column's segments: the validity, or the values without it.
pub(crate) struct Half {
    column: Arc<Column>,
    valid: bool,
    /// The column as its values alone: never null.
    values: DuckDbColumnDef,
}

impl Half {
    pub(crate) fn new(column: &Arc<Column>, valid: bool) -> Self {
        let def = column.def();
        let values = DuckDbColumnDef {
            nullable: false,
            vortex_dtype: def.vortex_dtype.as_nonnullable(),
            ..def.clone()
        };
        Self {
            column: Arc::clone(column),
            valid,
            values,
        }
    }
}

impl Codec for Half {
    type Inputs = Blocks;
    type Opened = Segment;

    fn dtype(&self) -> DType {
        if self.valid {
            DType::Bool(Nullability::NonNullable)
        } else {
            self.values.vortex_dtype.clone()
        }
    }

    fn open(&self, part: u32, inputs: Bound<'_, Blocks>) -> VortexResult<Opening<Self>> {
        let mut blocks = Payloads::default();
        for (id, block) in self
            .column
            .half(part as usize, self.valid)
            .into_iter()
            .zip(inputs)
        {
            blocks.insert(id, block);
        }
        Ok(Step::Ready(
            Segment {
                start: self.column.segments.data[part as usize].row_start,
                blocks,
            },
            size_of::<Segment>(),
        ))
    }

    fn decode(&self, run: Run<'_, Segment>, _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let (rows, blocks) = Column::selected(run)?;
        let segments = &self.column.segments;
        if self.valid {
            let valid = ValidityDecoder::decode_column_validity(
                &segments.validity,
                &segments.data,
                &blocks,
                &rows,
                true,
            )?;
            Ok(valid.to_vortex().to_array(usize::try_from(rows.len())?))
        } else {
            PrimitiveDecoder::decode_fixed_column(
                &self.values,
                &segments.data,
                &blocks,
                &rows,
                &DecodedValidity::NonNullable,
            )
        }
    }
}

impl Column {
    pub(crate) fn apart(
        self: &Arc<Self>,
        halves: &[Arc<Half>; 2],
        part: usize,
        inputs: &Blocks,
        rows: u64,
    ) -> VortexResult<Plan> {
        let ids = self.blocks(part);
        let leaf = |half: &Arc<Half>| -> VortexResult<Arc<Plan>> {
            let blocks = self
                .half(part, half.valid)
                .into_iter()
                .map(|id| {
                    let at = ids
                        .iter()
                        .position(|other| *other == id)
                        .ok_or_else(|| vortex_err!("block {id} is not of segment {part}"))?;
                    Ok(inputs[at].clone())
                })
                .collect::<VortexResult<Blocks>>()?;
            Ok(Arc::new(Plan::leaf(
                rows,
                half.leaf(u32::try_from(part)?, blocks),
            )))
        };
        let plan = Plan::nullable(leaf(&halves[0])?, leaf(&halves[1])?)?;
        // Both halves read the same blocks, so the node holds them.
        Ok(inputs.iter().fold(plan, |plan, block| plan.holding(block)))
    }
}
