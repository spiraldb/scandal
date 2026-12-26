//! Repetition and definition levels live inside the data pages. A repeated
//! field therefore produces whole values in parent rows, even for nested lists.

mod list;
mod pages;
mod values;

use std::ops::Range;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef as ArrowArray, RecordBatch};
use arrow_schema::{DataType, FieldRef};
use bytes::Bytes;
use parquet::arrow::array_reader::RowGroups;
use parquet::arrow::arrow_reader::ParquetRecordBatchReader;
use parquet::arrow::{FieldLevels, ProjectionMask, parquet_to_arrow_field_levels};
use parquet::column::page::PageIterator;
use parquet::errors::{ParquetError, Result as ParquetResult};
use parquet::file::metadata::{ParquetMetaData, RowGroupMetaData};
use parquet::file::page_index::offset_index::PageLocation;
use scandal_next::plan::{Buffer, Cell, Children, ColumnPlan as Plan, Step};
use scandal_parquet::pages::{PageRangePlanner, SparseChunkReader};
use scandal_parquet::shredded_pack::{count_arrow_leaves, import_arrow_to_vortex, nested_pages};
use vortex_array::arrays::BoolArray;
use vortex_array::dtype::{DType, Nullability};
use vortex_array::{ArrayRef, IntoArray};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::footer::Footer;

/// Each physical projection decodes one root, with a single child at every
/// struct on the path to the requested field.
fn descend(batch: &RecordBatch, depth: usize) -> &ArrowArray {
    let mut array = batch.column(0);
    for _ in 0..depth {
        array = array.as_struct().column(0);
    }
    array
}

/// With `apart`, lists of plain values are their offsets and their elements.
pub(super) fn plan(
    footer: &Arc<Footer>, group: usize, field: FieldRef, dtype: DType, leaves: &[usize], apart: bool,
) -> VortexResult<Plan> {
    let rows = u64::try_from(footer.metadata.row_group(group).num_rows())?;
    let root = Nested { footer, group, rows, apart };
    Ok(root.lower(field, dtype, leaves, 0, false)?.0)
}

struct Nested<'a> {
    footer: &'a Arc<Footer>,
    group: usize,
    rows: u64,
    apart: bool,
}

impl Nested<'_> {
    /// Prefer the smallest non-repeated path for the ancestor definition levels.
    /// Pass the same decoded cell up through any chain of nullable ancestors.
    fn lower(
        &self, field: FieldRef, dtype: DType, leaves: &[usize], depth: usize, share: bool,
    ) -> VortexResult<(Plan, Option<Cell<RecordBatch>>)> {
        vortex_ensure!(!leaves.is_empty() && count_arrow_leaves(field.data_type()) == leaves.len(),
            "inconsistent Parquet leaves for {}", field.name());
        if let (DataType::Struct(children), DType::Struct(fields, nullability)) = (field.data_type(), &dtype) {
            let mut plans = Vec::with_capacity(children.len());
            let mut source = None;
            let group = self.footer.metadata.row_group(self.group);
            let cheapest = leaves.iter().enumerate().min_by_key(|(_, leaf)| {
                let col = group.column(**leaf);
                (col.column_descr().max_rep_level(), col.compressed_size())
            }).unwrap().0;
            let mut start = 0;
            for (i, child) in children.iter().enumerate() {
                let child_type = fields.field_by_index(i).ok_or_else(|| vortex_err!("missing struct child"))?;
                let end = start + count_arrow_leaves(child.data_type());
                let anchor = (start..end).contains(&cheapest) && (share || nullability.is_nullable());
                let (plan, cell) = self.lower(child.clone(), child_type, &leaves[start..end], depth + 1, anchor)?;
                if anchor { source = cell; }
                plans.push(Arc::new(plan));
                start = end;
            }
            let validity = if nullability.is_nullable() {
                let cell = source.clone().ok_or_else(|| vortex_err!("no definition levels for {}", field.name()))?;
                let validity = Plan::array(self.rows, DType::Bool(Nullability::NonNullable), cell, move |batch| {
                    let array = descend(&batch, depth);
                    Ok(BoolArray::from_iter((0..array.len()).map(|i| array.is_valid(i))).into_array())
                });
                Some(Arc::new(validity))
            } else { None };
            let mut plan = Plan::structure(self.rows, dtype, Children::resident(plans), validity)?;
            if !share && let Some(cell) = &source { plan = plan.holding(cell); }
            return Ok((plan, if share { source } else { None }));
        }

        let schema = self.footer.metadata.file_metadata().schema_descr();
        let mask = ProjectionMask::leaves(schema, leaves.iter().copied());
        let levels = parquet_to_arrow_field_levels(schema, mask, Some(self.footer.schema.arrow_schema().fields()))
            .map_err(|e| vortex_err!("{e}"))?;
        let group = self.footer.metadata.row_group(self.group);
        let chunks = leaves.iter().map(|&i| PageRangePlanner::validate_chunk_bounds(group.column(i), self.footer.len))
            .collect::<VortexResult<Vec<_>>>()?;
        let mut pack = Pack {
            footer: self.footer.clone(), group: self.group, rows: self.rows, leaves: leaves.into(),
            field, dtype: dtype.clone(), depth, levels, chunks, apart: false,
        };
        pack.apart = self.apart && depth == 0 && !share && pack.splittable();
        let pack = Arc::new(pack);
        let whole = Window { pack: pack.clone(), rows: 0..self.rows, indexes: Arc::from([]) };
        let inputs = pack.chunks.iter().map(|range| self.footer.need(range)).collect::<VortexResult<Vec<_>>>();
        if share {
            let cell = Cell::read(inputs?, move |inputs| {
                let batch = whole.decode(whole.pack.chunks.iter().cloned().zip(inputs.map(|bytes| bytes.clone().into_bytes())))?;
                let weight = batch.get_array_memory_size();
                Ok(Step::Ready(batch, weight))
            });
            let plan = Plan::array(self.rows, dtype, cell.clone(), move |batch| pack.import(&batch));
            return Ok((plan, Some(cell)));
        }
        let coarse = inputs.map(|inputs| whole.plan(inputs.into_iter().map(Buffer::Read).collect(), pack.chunks.clone()));
        Ok((pack.refine(coarse)?, None))
    }
}

struct Pack {
    footer: Arc<Footer>,
    group: usize,
    rows: u64,
    leaves: Vec<usize>,
    chunks: Vec<Range<u64>>,
    field: FieldRef,
    dtype: DType,
    depth: usize,
    levels: FieldLevels,
    /// Whether the lists are planned as offsets and elements.
    apart: bool,
}

impl Pack {
    fn import(&self, batch: &RecordBatch) -> VortexResult<ArrayRef> {
        import_arrow_to_vortex(descend(batch, self.depth).clone(), &self.field, &self.dtype, &self.footer.session)
    }
}

struct Window {
    pack: Arc<Pack>,
    rows: Range<u64>,
    /// Empty for a whole chunk, otherwise in physical projection order.
    indexes: Arc<[Arc<[PageLocation]>]>,
}

impl Window {
    fn plan(self, inputs: Vec<Buffer<Cell<Bytes>>>, ranges: Vec<Range<u64>>) -> Plan {
        if self.pack.apart { return self.apart(inputs, ranges, &[]) }
        let rows = self.rows.end - self.rows.start;
        let dtype = self.pack.dtype.clone();
        Plan::array(rows, dtype, inputs, move |inputs| {
            let bytes = inputs.map(|input| match input {
                Buffer::Read(bytes) => bytes.clone().into_bytes(),
                Buffer::Shared(bytes) => Bytes::clone(&bytes),
            });
            let batch = self.decode(ranges.iter().cloned().zip(bytes))?;
            self.pack.import(&batch)
        })
    }

    fn decode(&self, slices: impl Iterator<Item = (Range<u64>, Bytes)>) -> VortexResult<RecordBatch> {
        let reader = SparseChunkReader::from_slices(self.pack.footer.len, &slices.collect::<Vec<_>>())?;
        let group = Resident { window: self, reader: Arc::new(reader) };
        let rows = usize::try_from(self.rows.end - self.rows.start)?;
        let mut batches = ParquetRecordBatchReader::try_new_with_row_groups(&self.pack.levels, &group, rows, None)
            .map_err(|e| vortex_err!("{e}"))?;
        let batch = batches.next().transpose().map_err(|e| vortex_err!("{e}"))?
            .ok_or_else(|| vortex_err!("missing nested Parquet rows"))?;
        vortex_ensure!(batch.num_rows() == rows && batch.num_columns() == 1 && batches.next().is_none(),
            "nested Parquet pages disagree with parent rows {:?}", self.rows);
        Ok(batch)
    }
}

struct Resident<'a> {
    window: &'a Window,
    reader: Arc<SparseChunkReader>,
}

impl RowGroups for Resident<'_> {
    fn num_rows(&self) -> usize { (self.window.rows.end - self.window.rows.start) as usize }

    fn column_chunks(&self, column: usize) -> ParquetResult<Box<dyn PageIterator>> {
        let pack = &self.window.pack;
        let i = pack.leaves.binary_search(&column)
            .map_err(|_| ParquetError::General(format!("undeclared nested column {column}")))?;
        nested_pages(self.reader.clone(), pack.footer.metadata.clone(), pack.group, column,
            self.window.indexes.get(i), self.window.rows.clone())
    }

    fn row_groups(&self) -> Box<dyn Iterator<Item = &RowGroupMetaData> + '_> {
        Box::new(std::iter::once(self.metadata().row_group(self.window.pack.group)))
    }

    fn metadata(&self) -> &ParquetMetaData { &self.window.pack.footer.metadata }
}
