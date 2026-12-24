mod aggregates;
mod filters;
mod io;
mod ordering;
mod zones;

use std::sync::Arc;

use bytes::Bytes;
use futures::FutureExt;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::{Alignment, ByteBuffer};
use vortex_error::VortexResult;
use vortex_expr::{and, col, eq, gt_eq, lit, root};

use crate::compile::{ScanProgram, ZoneStats};
use crate::io::{
    ByteRead, FetchPriority, IoIntent, IoRequest, ObjectId, ObjectIdentity, ObjectSpec,
    PhysicalReadResult, ReadTarget,
};
use crate::operator::scan::ScanRequest;
use crate::plan::{
    AggRequest, AggregateFnVTableExt, ColumnSelection, DecodeContext, FieldOrdinal, FieldSource,
    IoContext, LeafNode, NumericalAggregateOpts, Plan, ReadBuffers, RowSet, ZoneBounds,
    ZoneSelection, ZoneSource,
};

use super::{Scan, ScanOrder, ScanWorkerProgress};
use crate::plan::FieldMaskExt;

#[derive(Debug)]
struct IoLeaf {
    object: ObjectId,
    offset: u64,
    rows: u64,
    dtype: DType,
}

impl LeafNode for IoLeaf {
    fn row_count(&self) -> u64 {
        self.rows
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn reads(
        &self,
        _rows: &RowSet,
        _: &crate::plan::ReadBuffers,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<crate::plan::ReadDiscovery> {
        out.push(IoRequest::new(
            ReadTarget {
                object: self.object,
                read: ByteRead::Range {
                    byte_offset: self.offset,
                    len_bytes: u32::try_from(self.rows * 4).unwrap_or(u32::MAX),
                    alignment: Alignment::new(1),
                },
            },
            IoIntent::Fetch(FetchPriority::Normal),
        ));
        Ok(crate::plan::ReadDiscovery::Complete)
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        _cx: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        let target = ReadTarget {
            object: self.object,
            read: ByteRead::Range {
                byte_offset: self.offset,
                len_bytes: u32::try_from(self.rows * 4).unwrap_or(u32::MAX),
                alignment: Alignment::new(1),
            },
        };
        let handle = bufs
            .get(&target)
            .ok_or_else(|| vortex_error::vortex_err!("missing ReadTarget"))?;
        let bytes = handle.as_host();
        let mut vals = Vec::with_capacity(usize::try_from(rows.len()).unwrap_or(0));
        for r in rows.to_runs_vec() {
            for row_id in r {
                let off = usize::try_from(row_id).unwrap_or(0) * 4;
                vals.push(i32::from_le_bytes([
                    bytes[off],
                    bytes[off + 1],
                    bytes[off + 2],
                    bytes[off + 3],
                ]));
            }
        }
        Ok(PrimitiveArray::from_iter(vals).into_array())
    }
}

#[derive(Debug)]
struct TwoColTable {
    dtype: DType,
    c0: Arc<Plan>,
    c1: Arc<Plan>,
}

impl FieldSource for TwoColTable {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn field_plans(
        &self,
        masks: &[crate::plan::FieldMask],
    ) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        let mut out = Vec::new();
        for idx in masks.resolve_struct_indices(&self.dtype) {
            match idx {
                0 => out.push((0, Arc::clone(&self.c0))),
                1 => out.push((1, Arc::clone(&self.c1))),
                _ => {}
            }
        }
        Ok(out)
    }
}
