//! Repetition and definition levels live inside the data pages. A repeated
//! field has separate parent and element coordinates.

mod indexed;
mod list;
mod pages;
mod streams;
mod values;

use std::ops::Range;
use std::sync::Arc;

use crate::pages::{PageRangePlanner, SparseChunkReader};
use crate::shredded_pack::{count_arrow_leaves, import_node, nested_pages};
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
use scandal::plan::{Buffer, Cell, ColumnPlan as Plan, PhysicalPath, Step};
use vortex_array::IntoArray;
use vortex_array::arrays::BoolArray;
use vortex_array::dtype::{DType, Nullability};
use vortex_array::memory::MemorySessionExt;
use vortex_array::validity::Validity;
use vortex_buffer::BitBuffer;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::ParquetBloom;
use crate::dictionary::Dictionary;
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

// A window supplies all enclosing validity streams with its values. They
// have the same page boundaries and depend on the same level decoder.
type Columns = (Plan, Vec<Plan>);

/// Walk Arrow and Parquet in file order. The plan owns the struct assembly.
pub(super) fn plan(
    footer: &Arc<Footer>,
    group: usize,
    root: FieldRef,
    dtype: DType,
    leaves: &[usize],
) -> VortexResult<Arc<Plan>> {
    vortex_ensure!(
        !leaves.is_empty() && count_arrow_leaves(root.data_type()) == leaves.len(),
        "inconsistent Parquet leaves for {}",
        root.name()
    );
    let metadata = footer.metadata.row_group(group);
    let rows = u64::try_from(metadata.num_rows())?;
    let mut start = 0;
    let mut parents: Vec<(usize, bool)> = vec![];
    let mut valid = None;
    PhysicalPath::bind(&dtype, rows, |path, dtype| {
        if dtype.is_struct() {
            return Ok(None);
        }
        let mut field = &root;
        let mut ancestors = vec![];
        // Each struct occupies a contiguous interval of leaves. One
        // non-repeated child with no nulls proves all its ancestors present.
        parents.retain(|&(end, _)| end > start);
        for (depth, (i, _)) in path.iter().enumerate() {
            let DataType::Struct(fields) = field.data_type() else {
                return Err(vortex_err!("expected Parquet struct"));
            };
            if depth == parents.len() {
                let end = start + count_arrow_leaves(field.data_type());
                let needs_flags = field.is_nullable()
                    && !leaves[start..end].iter().any(|&i| {
                        let c = metadata.column(i);
                        c.column_descr().max_rep_level() == 0
                            && c.statistics().and_then(|s| s.null_count_opt()) == Some(0)
                    });
                parents.push((end, needs_flags));
            }
            ancestors.push(Node::Struct(field.is_nullable()));
            field = fields
                .get(i.0)
                .ok_or_else(|| vortex_err!("missing struct child"))?;
        }
        let end = start + count_arrow_leaves(field.data_type());
        let leaves = &leaves[start..end];
        start = end;
        let reader = match list::Split::new(footer, group, leaves, field, dtype, ancestors) {
            Some(split) => Reader::Split(split),
            None => {
                let schema = footer.metadata.file_metadata().schema_descr();
                let mask = ProjectionMask::leaves(schema, leaves.iter().copied());
                let levels = parquet_to_arrow_field_levels(
                    schema,
                    mask,
                    Some(footer.schema.arrow_schema().fields()),
                )
                .map_err(|e| vortex_err!("{e}"))?;
                Reader::Arrow(levels)
            }
        };
        let chunks = leaves
            .iter()
            .map(|&i| PageRangePlanner::validate_chunk_bounds(metadata.column(i), footer.len))
            .collect::<VortexResult<Vec<_>>>()?;
        let pack = Arc::new(Pack {
            footer: Arc::clone(footer),
            group,
            rows,
            leaves: leaves.into(),
            field: Arc::clone(field),
            dtype: dtype.clone(),
            depth: path.len(),
            flags: if parents.iter().any(|(_, needed)| *needed) {
                path.len()
            } else {
                0
            },
            reader,
            chunks,
        });
        let (mut values, flags) = pack.refine()?;
        if let &[leaf] = leaves
            && !field.data_type().is_nested()
            && ParquetBloom::supports(&footer.schema, field, leaf)
            && let Some(bloom) = crate::file::bloom(footer, group, leaf, rows, dtype, dtype)
        {
            values = values.with_membership(move |path| path.is_empty().then(|| bloom.clone()));
        }
        let mut streams = flags.into_iter();
        let flags = parents
            .iter()
            .map(|&(_, needed)| {
                let stream = streams.next();
                if needed {
                    Arc::new(stream.unwrap_or_else(|| unreachable!("declared ancestor flags")))
                } else {
                    Arc::clone(valid.get_or_insert_with(|| scandal::fields::all_valid(rows)))
                }
            })
            .collect();
        Ok(Some(PhysicalPath {
            values: Arc::new(values),
            flags,
        }))
    })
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
    flags: usize,
    reader: Reader,
}

enum Reader {
    Split(list::Split),
    Arrow(FieldLevels),
}

impl Pack {
    fn whole(self: &Arc<Self>) -> VortexResult<Columns> {
        let window = Window {
            pack: Arc::clone(self),
            rows: 0..self.rows,
            indexes: Arc::from([]),
        };
        let inputs = self
            .chunks
            .iter()
            .map(|range| self.footer.need(range).map(Buffer::Read))
            .collect::<VortexResult<_>>()?;
        Ok(window.plan(inputs, self.chunks.clone(), &[]))
    }
}

struct Window {
    pack: Arc<Pack>,
    rows: Range<u64>,
    /// Empty for a whole chunk, otherwise in physical projection order.
    indexes: Arc<[Arc<[PageLocation]>]>,
}

impl Window {
    fn chunk_bytes(span: scandal::plan::Span) -> Cell<Bytes> {
        Cell::keyed_range_in(span, None, (), |bytes, _, session| {
            Ok(Step::Ready(
                session
                    .allocator()
                    .copy_from(bytes.as_slice())
                    .freeze()
                    .into_bytes(),
                bytes.len(),
            ))
        })
    }

    fn plan(
        self,
        inputs: Vec<Buffer<Cell<Bytes>>>,
        ranges: Vec<Range<u64>>,
        dicts: &[Option<Dictionary>],
    ) -> Columns {
        let rows = self.rows.end - self.rows.start;
        let pack = Arc::clone(&self.pack);
        if matches!(pack.reader, Reader::Split(_)) {
            let (plan, levels) = self.apart(inputs, ranges, dicts);
            let flags = (0..pack.flags)
                .map(|depth| streams::Column::flags(levels.clone(), depth, rows))
                .collect();
            return (plan, flags);
        }
        let mut inputs = inputs;
        if self.indexes.is_empty()
            && let [Buffer::Read(span)] = inputs.as_slice()
        {
            inputs[0] = Buffer::Shared(Cell::keyed_range(*span, (), |b, _| {
                Ok(Step::Ready(b.clone().into_bytes(), b.len()))
            }));
        }
        let batch = Cell::read(inputs, move |inputs| {
            let bytes = inputs.map(|input| match input {
                Buffer::Read(bytes) => bytes.clone().into_bytes(),
                Buffer::Shared(bytes) => Bytes::clone(&bytes),
            });
            let batch = self.decode(ranges.iter().cloned().zip(bytes))?;
            let weight = batch.get_array_memory_size();
            Ok(Step::Ready(batch, weight))
        });
        let flags = (0..pack.flags)
            .map(|depth| {
                let allocator = pack.footer.session.allocator();
                Plan::array(
                    rows,
                    DType::Bool(Nullability::NonNullable),
                    batch.clone(),
                    move |batch| {
                        let array = descend(&batch, depth);
                        Ok(BoolArray::new(
                            BitBuffer::collect_bool_in(
                                array.len(),
                                |i| array.is_valid(i),
                                allocator.clone(),
                            ),
                            Validity::NonNullable,
                        )
                        .into_array())
                    },
                )
            })
            .collect();
        let plan = Plan::array(rows, pack.dtype.clone(), batch, move |batch| {
            import_node(
                Arc::clone(descend(&batch, pack.depth)),
                &pack.field,
                &pack.dtype,
                &pack.footer.session,
            )
        });
        (plan, flags)
    }

    fn decode(
        &self,
        slices: impl Iterator<Item = (Range<u64>, Bytes)>,
    ) -> VortexResult<RecordBatch> {
        let reader = SparseChunkReader::from_slices_in(
            self.pack.footer.len,
            &slices.collect::<Vec<_>>(),
            self.pack.footer.session.allocator(),
        )?;
        let group = Resident {
            window: self,
            reader: Arc::new(reader),
        };
        let rows = usize::try_from(self.rows.end - self.rows.start)?;
        let Reader::Arrow(levels) = &self.pack.reader else {
            unreachable!("split leaves decode their own pages")
        };
        let mut batches =
            ParquetRecordBatchReader::try_new_with_row_groups(levels, &group, rows, None)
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
