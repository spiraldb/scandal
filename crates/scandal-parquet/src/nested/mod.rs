//! Repetition and definition levels live inside the data pages. A repeated
//! field has separate parent and element coordinates.

mod list;
mod pages;
mod streams;
mod values;

use std::ops::Range;
use std::sync::Arc;

use crate::pages::{PageRangePlanner, SparseChunkReader};
use crate::shredded_pack::{count_arrow_leaves, import_arrow_to_vortex, nested_pages};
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
use scandal::plan::{Buffer, Cell, Children, ColumnPlan as Plan, FieldOrdinal, Step};
use vortex_array::arrays::BoolArray;
use vortex_array::dtype::{DType, Nullability};
use vortex_array::{ArrayRef, IntoArray};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::ParquetBloom;
use crate::footer::Footer;
use crate::levels::Node;

/// Each physical projection decodes one root, with a single child at every
/// struct on the path to the requested field.
fn descend(batch: &RecordBatch, depth: usize) -> &ArrowArray {
    let mut array = batch.column(0);
    for _ in 0..depth {
        array = array.as_struct().column(0);
    }
    array
}

/// Expose offsets and independent element fields whenever their levels are supported.
pub(super) fn plan(
    footer: &Arc<Footer>,
    group: usize,
    field: FieldRef,
    dtype: DType,
    leaves: &[usize],
) -> VortexResult<Plan> {
    let rows = u64::try_from(footer.metadata.row_group(group).num_rows())?;
    let root = Nested {
        footer,
        group,
        rows,
    };
    Ok(root.lower(field, dtype, leaves, &[], false)?.0)
}

struct Nested<'a> {
    footer: &'a Arc<Footer>,
    group: usize,
    rows: u64,
}

/// The exact same cell must be held above the struct and used by both
/// the projected value and every nullable ancestor on this path.
enum Anchor {
    Batch(Cell<RecordBatch>),
    Levels(Cell<streams::Column>),
}

impl Anchor {
    fn validity(&self, rows: u64, depth: usize) -> Plan {
        let dtype = DType::Bool(Nullability::NonNullable);
        match self {
            Self::Batch(cell) => Plan::array(rows, dtype, cell.clone(), move |batch| {
                let array = descend(&batch, depth);
                Ok(BoolArray::from_iter((0..array.len()).map(|i| array.is_valid(i))).into_array())
            }),
            Self::Levels(cell) => streams::Column::flags(cell.clone(), depth, rows),
        }
    }

    fn hold(&self, plan: Plan) -> Plan {
        match self {
            Self::Batch(cell) => plan.holding(cell),
            Self::Levels(cell) => plan.holding(cell),
        }
    }
}

type Witnesses = Vec<(Vec<FieldOrdinal>, Anchor)>;

impl Nested<'_> {
    /// Every non-repeated path can supply its enclosing validity streams.
    fn lower(
        &self,
        field: FieldRef,
        dtype: DType,
        leaves: &[usize],
        ancestors: &[Node],
        share: bool,
    ) -> VortexResult<(Plan, Witnesses)> {
        vortex_ensure!(
            !leaves.is_empty() && count_arrow_leaves(field.data_type()) == leaves.len(),
            "inconsistent Parquet leaves for {}",
            field.name()
        );
        let group = self.footer.metadata.row_group(self.group);
        let cheapest = leaves
            .iter()
            .enumerate()
            .min_by_key(|(_, leaf)| group.column(**leaf).compressed_size())
            .unwrap_or_else(|| unreachable!("nonempty leaves checked above"))
            .0;
        if let (DataType::Struct(children), DType::Struct(fields, nullability)) =
            (field.data_type(), &dtype)
        {
            let mut plans = Vec::with_capacity(children.len());
            // A complete non-repeated path witnesses every ancestor.
            let complete = nullability.is_nullable()
                && leaves.iter().any(|&i| {
                    let c = group.column(i);
                    c.column_descr().max_rep_level() == 0
                        && c.statistics().and_then(|s| s.null_count_opt()) == Some(0)
                });
            let mut sources = Vec::new();
            let mut path = ancestors.to_vec();
            path.push(Node::Struct(field.is_nullable()));
            let mut start = 0;
            for (i, child) in children.iter().enumerate() {
                let child_type = fields
                    .field_by_index(i)
                    .ok_or_else(|| vortex_err!("missing struct child"))?;
                let end = start + count_arrow_leaves(child.data_type());
                let (plan, witnesses) = self.lower(
                    Arc::clone(child),
                    child_type,
                    &leaves[start..end],
                    &path,
                    share || nullability.is_nullable() && !complete,
                )?;
                for (mut path, cell) in witnesses {
                    path.insert(0, FieldOrdinal(i));
                    sources.push((path, cell));
                }
                let plan = if end == start + 1
                    && !child.data_type().is_nested()
                    && ParquetBloom::supports(&self.footer.schema, child, leaves[start])
                    && let Some(bloom) = crate::file::bloom(
                        self.footer,
                        self.group,
                        leaves[start],
                        self.rows,
                        plan.dtype(),
                    ) {
                    plan.with_evidence(bloom)
                } else {
                    plan
                };
                plans.push(Arc::new(plan));
                start = end;
            }
            let validity = if complete {
                Some(Arc::new(Plan::constant(self.rows, true.into())))
            } else if nullability.is_nullable() {
                Some(Plan::struct_flags(
                    sources
                        .iter()
                        .map(|(path, cell)| {
                            (
                                path.clone(),
                                Arc::new(cell.validity(self.rows, ancestors.len())),
                            )
                        })
                        .collect(),
                )?)
            } else {
                None
            };
            let mut plan = Plan::structure(self.rows, dtype, Children::resident(plans), validity)?;
            if !share {
                for (_, cell) in sources.drain(..) {
                    plan = cell.hold(plan);
                }
            }
            return Ok((plan, sources));
        }

        let schema = self.footer.metadata.file_metadata().schema_descr();
        let mask = ProjectionMask::leaves(schema, leaves.iter().copied());
        let levels = parquet_to_arrow_field_levels(
            schema,
            mask,
            Some(self.footer.schema.arrow_schema().fields()),
        )
        .map_err(|e| vortex_err!("{e}"))?;
        let chunks = leaves
            .iter()
            .map(|&i| PageRangePlanner::validate_chunk_bounds(group.column(i), self.footer.len))
            .collect::<VortexResult<Vec<_>>>()?;
        let mut pack = Pack {
            footer: Arc::clone(self.footer),
            group: self.group,
            rows: self.rows,
            leaves: leaves.into(),
            field,
            dtype: dtype.clone(),
            anchor: cheapest,
            ancestors: ancestors.to_vec(),
            levels,
            chunks,
            apart: false,
        };
        pack.apart = pack.splittable();
        let pack = Arc::new(pack);
        let whole = Window {
            pack: Arc::clone(&pack),
            rows: 0..self.rows,
            indexes: Arc::from([]),
        };
        let inputs = pack
            .chunks
            .iter()
            .map(|range| self.footer.need(range))
            .collect::<VortexResult<Vec<_>>>();
        if share && pack.apart {
            let (plan, path) = whole.apart(
                inputs?.into_iter().map(Buffer::Read).collect(),
                pack.chunks.clone(),
                &[],
            );
            return Ok((plan, vec![(vec![], Anchor::Levels(path))]));
        }
        if share {
            let cell = Cell::read(inputs?, move |inputs| {
                let batch = whole.decode(
                    whole
                        .pack
                        .chunks
                        .iter()
                        .cloned()
                        .zip(inputs.map(|bytes| bytes.clone().into_bytes())),
                )?;
                let weight = batch.get_array_memory_size();
                Ok(Step::Ready(batch, weight))
            });
            // One physical leaf determines its ancestor path. A list of
            // structs can instead have a different projection at each bind.
            let cell = match leaves {
                &[leaf] => cell.keyed::<RecordBatch>(
                    self.footer.object,
                    self.footer.len,
                    self.footer.ordinal(self.group, leaf),
                ),
                _ => cell,
            };
            let plan = Plan::array(self.rows, dtype, cell.clone(), move |batch| {
                pack.import(&batch)
            });
            return Ok((plan, vec![(vec![], Anchor::Batch(cell))]));
        }
        let coarse = inputs.map(|inputs| {
            whole.plan(
                inputs.into_iter().map(Buffer::Read).collect(),
                pack.chunks.clone(),
            )
        });
        Ok((pack.refine(coarse)?, vec![]))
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
    anchor: usize,
    ancestors: Vec<Node>,
    levels: FieldLevels,
    /// Whether the lists are planned as offsets and elements.
    apart: bool,
}

impl Pack {
    fn import(&self, batch: &RecordBatch) -> VortexResult<ArrayRef> {
        import_arrow_to_vortex(
            Arc::clone(descend(batch, self.ancestors.len())),
            &self.field,
            &self.dtype,
            &self.footer.session,
        )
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
        if self.pack.apart {
            return self.apart(inputs, ranges, &[]).0;
        }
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

    fn decode(
        &self,
        slices: impl Iterator<Item = (Range<u64>, Bytes)>,
    ) -> VortexResult<RecordBatch> {
        let reader =
            SparseChunkReader::from_slices(self.pack.footer.len, &slices.collect::<Vec<_>>())?;
        let group = Resident {
            window: self,
            reader: Arc::new(reader),
        };
        let rows = usize::try_from(self.rows.end - self.rows.start)?;
        let mut batches = ParquetRecordBatchReader::try_new_with_row_groups(
            &self.pack.levels,
            &group,
            rows,
            None,
        )
        .map_err(|e| vortex_err!("{e}"))?;
        let batch = batches
            .next()
            .transpose()
            .map_err(|e| vortex_err!("{e}"))?
            .ok_or_else(|| vortex_err!("missing nested Parquet rows"))?;
        vortex_ensure!(
            batch.num_rows() == rows && batch.num_columns() == 1 && batches.next().is_none(),
            "nested Parquet pages disagree with parent rows {:?}",
            self.rows
        );
        Ok(batch)
    }
}

struct Resident<'a> {
    window: &'a Window,
    reader: Arc<SparseChunkReader>,
}

impl RowGroups for Resident<'_> {
    fn num_rows(&self) -> usize {
        usize::try_from(self.window.rows.end - self.window.rows.start)
            .unwrap_or_else(|_| unreachable!("resident row window fits in memory"))
    }

    fn column_chunks(&self, column: usize) -> ParquetResult<Box<dyn PageIterator>> {
        let pack = &self.window.pack;
        let i = pack
            .leaves
            .binary_search(&column)
            .map_err(|_| ParquetError::General(format!("undeclared nested column {column}")))?;
        nested_pages(
            Arc::clone(&self.reader),
            Arc::clone(&pack.footer.metadata),
            pack.group,
            column,
            self.window.indexes.get(i),
            self.window.rows.clone(),
        )
    }

    fn row_groups(&self) -> Box<dyn Iterator<Item = &RowGroupMetaData> + '_> {
        Box::new(std::iter::once(
            self.metadata().row_group(self.window.pack.group),
        ))
    }

    fn metadata(&self) -> &ParquetMetaData {
        &self.window.pack.footer.metadata
    }
}
