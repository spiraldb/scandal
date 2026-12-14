// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! A single immutable object. Leaves know only a byte range, its type and row count.

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;

use scandal::compile::ZoneStats;
use scandal::compile::evidence::ZoneFacts;
use scandal::io::{
    ByteRead, CoalesceConfig, FetchPriority, IoIntent, IoLimits, IoRequest, IoScheduler, ObjectId,
    ObjectIdentity, ObjectSpec, ReadTarget,
};
use scandal::kernel::LateMaterializationMode;
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOptions, ScanOrder};
use scandal::plan::{
    BoundExpression, ColMask, DecodeCx, DeleteSource, Expression, FieldId, FieldMask, FieldMaskOps,
    FieldSource, LeafNode, Plan, ReadBuffers, RowSet, ShareId, ZoneBounds, ZoneSource, and, col,
    gt_eq, is_null, lit, lt, or,
};
use scandal::split::ResolvedDeleteSource;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::evidence::Evidence;
use super::{Case, Direction, Materialization, Output, Predicate};

const NUMBER: DType = DType::Primitive(PType::I32, Nullability::Nullable);
const INDEX: DType = DType::Primitive(PType::U32, Nullability::NonNullable);

pub(super) struct Engine {
    pub evidence: Evidence,
    pub scan: Arc<Scan>,
    pub io: Arc<IoScheduler>,
    pub storage: ByteBuffer,
    pub object: ObjectId,
}

#[derive(Debug)]
struct Page {
    target: ReadTarget,
    dtype: DType,
    count: usize,
}

impl LeafNode for Page {
    fn row_count(&self) -> u64 {
        self.count as u64
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
        if !rows.is_empty() {
            out.push(IoRequest::new(
                self.target,
                IoIntent::Fetch(FetchPriority::Normal),
            ));
        }
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        _cx: &mut DecodeCx<'_>,
    ) -> VortexResult<ArrayRef> {
        let mut selected = Vec::new();
        if !rows.is_empty() {
            let bytes = bufs
                .get(&self.target)
                .ok_or_else(|| vortex_err!("missing page {:?}", self.target))?
                .as_host();
            let width = if self.dtype == INDEX { 4 } else { 5 };
            if bytes.len() != self.count * width {
                vortex_bail!("wrong page size for {:?}", self.target);
            }
            for run in rows.to_runs_vec() {
                if run.end > self.row_count() {
                    vortex_bail!("row range {run:?} exceeds page {:?}", self.target);
                }
                let start = usize::try_from(run.start).map_err(|_| vortex_err!("invalid start"))?;
                let end = usize::try_from(run.end).map_err(|_| vortex_err!("invalid end"))?;
                selected.extend_from_slice(&bytes.as_slice()[start * width..end * width]);
            }
        }
        if self.dtype == INDEX {
            Ok(PrimitiveArray::from_iter(
                selected
                    .as_chunks::<4>()
                    .0
                    .iter()
                    .map(|b| u32::from_le_bytes(*b)),
            )
            .into_array())
        } else {
            Ok(PrimitiveArray::from_option_iter(
                selected
                    .as_chunks::<5>()
                    .0
                    .iter()
                    .map(|b| (b[0] != 0).then(|| i32::from_le_bytes([b[1], b[2], b[3], b[4]]))),
            )
            .into_array())
        }
    }
}

#[derive(Debug)]
struct PartitionFields {
    dtype: DType,
    columns: [Arc<Plan>; 3],
}

impl FieldSource for PartitionFields {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        Ok(FieldMaskOps::resolve_struct_indices(&self.dtype, masks)
            .into_iter()
            .map(|i| (i, Arc::clone(&self.columns[i])))
            .collect())
    }
}

/// Intersect global cuts with one partition, retaining file coordinates.
fn spans(range: Range<usize>, cuts: &[usize]) -> impl Iterator<Item = Range<usize>> {
    let mut start = range.start;
    cuts.iter()
        .copied()
        .filter(move |&cut| range.start < cut && cut < range.end)
        .chain([range.end])
        .filter_map(move |end| {
            let span = start..end;
            start = end;
            (!span.is_empty()).then_some(span)
        })
}

struct Writer {
    object: ObjectId,
    bytes: Vec<u8>,
}

impl Writer {
    fn page(&mut self, start: usize, dtype: DType, count: usize) -> VortexResult<Arc<Plan>> {
        let len =
            u32::try_from(self.bytes.len() - start).map_err(|_| vortex_err!("page too large"))?;
        Ok(Arc::new(Plan::Leaf(Arc::new(Page {
            target: ReadTarget::new(self.object, ByteRead::range(start as u64, len)),
            dtype,
            count,
        }))))
    }

    fn indices(&mut self, values: impl ExactSizeIterator<Item = usize>) -> VortexResult<Arc<Plan>> {
        let start = self.bytes.len();
        let count = values.len();
        for value in values {
            let index = u32::try_from(value).map_err(|_| vortex_err!("index overflow"))?;
            self.bytes.extend(index.to_le_bytes());
        }
        self.page(start, INDEX, count)
    }

    fn numbers(&mut self, values: &[Option<i32>]) -> VortexResult<Arc<Plan>> {
        let start = self.bytes.len();
        for value in values {
            self.bytes.push(u8::from(value.is_some()));
            self.bytes.extend(value.unwrap_or_default().to_le_bytes());
        }
        self.page(start, NUMBER, values.len())
    }

    fn column(
        &mut self,
        range: Range<usize>,
        cuts: &[usize],
        dictionary: bool,
        value: impl Fn(usize) -> Option<i32>,
    ) -> VortexResult<Arc<Plan>> {
        let mut pages = Vec::new();
        for span in spans(range, cuts) {
            let values: Vec<_> = span.map(&value).collect();
            if dictionary {
                // The null, if present, lives in the dictionary alongside other values.
                let mut keys = BTreeMap::new();
                let mut unique = Vec::new();
                let codes = values.into_iter().map(|v| {
                    *keys.entry(v).or_insert_with(|| {
                        unique.push(v);
                        unique.len() - 1
                    })
                });
                let codes = self.indices(codes)?;
                let id = ShareId(self.bytes.len() as u64);
                pages.push(Arc::new(Plan::dict(
                    codes,
                    self.numbers(&unique)?,
                    true,
                    id,
                )));
            } else {
                pages.push(self.numbers(&values)?);
            }
        }
        match pages.as_slice() {
            [only] => Ok(Arc::clone(only)),
            _ => Plan::try_from_partitions(NUMBER, pages),
        }
    }
}

#[derive(Debug)]
struct Scores {
    bounds: ZoneBounds,
    input: BoundExpression,
    facts: Arc<ZoneFacts>,
}

impl ZoneSource for Scores {
    fn zone_bounds(&self) -> ZoneBounds {
        self.bounds.clone()
    }

    fn resident_zone_facts(
        &self,
        input: Option<&BoundExpression>,
    ) -> VortexResult<Option<Arc<ZoneFacts>>> {
        Ok((input == Some(&self.input)).then(|| Arc::clone(&self.facts)))
    }
}

impl Scores {
    fn new(c: &Case, range: Range<usize>, dtype: &DType) -> VortexResult<Self> {
        let base = range.start;
        let mut bounds = Vec::new();
        let mut stats = Vec::new();
        for zone in spans(range, &c.layout.zones) {
            bounds.push((zone.start - base) as u64..(zone.end - base) as u64);
            let scores = c.rows[zone.clone()].iter().map(|r| r.score);
            let values = scores.clone().flatten();
            let stat = ZoneStats {
                min: values.clone().min().map(Scalar::from),
                max: values.max().map(Scalar::from),
                null_count: Some(scores.filter(Option::is_none).count() as u64),
                nan_count: Some(0),
                is_exact: true,
            };
            // Independent oracle over sorted, non-null values for this slice.
            let mut sorted: Vec<_> = c.rows[zone.clone()]
                .iter()
                .filter_map(|row| row.score)
                .collect();
            sorted.sort_unstable();
            assert_eq!(stat.min, sorted.first().copied().map(Scalar::from));
            assert_eq!(stat.max, sorted.last().copied().map(Scalar::from));
            assert_eq!(stat.null_count, Some((zone.len() - sorted.len()) as u64));
            stats.push(Some(stat));
        }
        let bounds = ZoneBounds::Ragged(bounds.into());
        let input = col("score").bind(dtype)?;
        let facts = Arc::new(ZoneFacts::column(bounds.clone(), input.clone(), stats)?);
        Ok(Self {
            bounds,
            input,
            facts,
        })
    }
}

impl Predicate {
    pub(super) fn expression(&self) -> Expression {
        match self {
            Self::Less(x) => lt(col("score"), lit(*x)),
            Self::PayloadLess(x) => lt(col("payload"), lit(*x)),
            Self::AtLeast(x) => gt_eq(col("score"), lit(*x)),
            Self::IsNull => is_null(col("score")),
            Self::And(a, b) => and(a.expression(), b.expression()),
            Self::Or(a, b) => or(a.expression(), b.expression()),
        }
    }
}

fn output_dtype(c: &Case) -> DType {
    if c.ordinal {
        DType::struct_(
            [("id", INDEX), ("payload", NUMBER)],
            Nullability::NonNullable,
        )
    } else {
        DType::struct_([("payload", NUMBER)], Nullability::NonNullable)
    }
}

pub(super) fn build(c: &Case) -> VortexResult<Engine> {
    let io = Arc::new(IoScheduler::new(IoLimits::new(0, c.reads), None));
    let layout = &c.layout;
    let object = io.register(ObjectSpec::new(
        ObjectIdentity::named("memory://generated"),
        c.reads,
        (layout.merge > 0).then(|| CoalesceConfig::new(0, layout.merge as u64)),
        None,
    ));
    let mut writer = Writer {
        object,
        bytes: Vec::new(),
    };
    let dtype = DType::struct_(
        [("score", NUMBER), ("id", INDEX), ("payload", NUMBER)],
        Nullability::NonNullable,
    );
    let deleted = RowSet::from_ranges(c.deletes.iter().map(|&row| row as u64..row as u64 + 1));
    let file_deletes: Arc<dyn DeleteSource> = Arc::new(ResolvedDeleteSource::new(deleted));
    let evidence = Evidence::new(c);
    let mut partitions = Vec::new();
    for span in spans(0..c.rows.len(), &layout.partitions) {
        let columns = [
            writer.column(span.clone(), &layout.scores, layout.dictionary, |i| {
                c.rows[i].score
            })?,
            writer.indices(span.clone())?,
            writer.column(span.clone(), &layout.payloads, layout.dictionary, |i| {
                c.rows[i].payload
            })?,
        ];
        let mut data = Arc::new(Plan::Struct {
            row_count: span.len() as u64,
            fields: Arc::new(PartitionFields {
                dtype: dtype.clone(),
                columns,
            }),
        });
        if layout.evidence {
            data = Arc::new(Plan::zoned(
                data,
                Arc::new(Scores::new(c, span.clone(), &dtype)?),
            ));
        }
        let data = evidence.index(c, span.clone(), data)?;
        partitions.push(data.with_file_deletes(Some(&file_deletes), span.start as u64)?);
    }
    let predicate = evidence.filter(c).bind(&dtype)?;
    let fields = if c.ordinal {
        vec![FieldId(1), FieldId(2)]
    } else {
        vec![FieldId(2)]
    };
    let request =
        ScanRequest::project_columns(&dtype, Some(predicate), ColMask::from_indices(fields))?;
    let expected = output_dtype(c);
    let actual = request.expected_output_dtype();
    if actual.as_ref() != Some(&expected) {
        vortex_bail!("compiled schema {actual:?}, expected {expected}");
    }
    let order = match c.direction {
        Direction::Forward => ScanOrder::RowOrdered,
        Direction::Reverse => ScanOrder::Reverse,
        Direction::Unordered => ScanOrder::Unordered,
    };
    let mode = match layout.materialization {
        Materialization::Adaptive => LateMaterializationMode::Adaptive,
        Materialization::Eager => LateMaterializationMode::AlwaysFuseSingleRtt,
        Materialization::Late => LateMaterializationMode::AlwaysLate,
    };
    let mut builder = Scan::builder_with_scheduler(
        Plan::try_from_partitions(dtype, partitions)?,
        request,
        Arc::clone(&io),
        order,
    )?
    .with_options(
        ScanOptions::new()
            .with_expected_workers(c.workers)
            .with_late_materialization_mode(mode),
    );
    if let Some(limit) = c.limit {
        builder = builder.with_row_limit(limit as u64);
    }
    Ok(Engine {
        evidence,
        scan: Arc::new(builder.start()),
        io,
        storage: ByteBuffer::from(writer.bytes),
        object,
    })
}

pub(super) fn decode(
    batch: ArrayRef,
    c: &Case,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Vec<Output>> {
    let expected = output_dtype(c);
    if batch.dtype() != &expected {
        vortex_bail!("batch schema {}, expected {expected}", batch.dtype());
    }
    let fields = batch.execute::<StructArray>(ctx)?;
    let ids = c
        .ordinal
        .then(|| {
            fields
                .unmasked_field(0)
                .clone()
                .execute::<PrimitiveArray>(ctx)
        })
        .transpose()?;
    let payload = fields.unmasked_field(usize::from(c.ordinal));
    let values = payload.clone().execute::<PrimitiveArray>(ctx)?;
    let mut output = Vec::with_capacity(payload.len());
    for (i, &value) in values.as_slice::<i32>().iter().enumerate() {
        output.push(Output {
            ordinal: ids.as_ref().map(|ids| ids.as_slice::<u32>()[i]),
            payload: values.is_valid(i, ctx)?.then_some(value),
        });
    }
    Ok(output)
}
