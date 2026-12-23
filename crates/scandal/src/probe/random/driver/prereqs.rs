//! Wave prerequisite resolution (`DeleteSource::preloaded` / `fetch_deleted` and `ZoneSource`
//! `(min, max)` zone-bound extraction) for [`super::RandomProbe`].

use std::sync::Arc;
use std::task::{Context, Poll};

use crate::io::IoScope;
use crate::kernel::SortOrder;
use crate::kernel::zone_set::ZoneSet;
use futures::future::BoxFuture;
use rustc_hash::FxHashMap;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::{AggregateFnVTableExt, NumericalAggregateOpts};
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_err};

use crate::plan::{
    AggRequest, DeleteSource, FieldOrdinal, IoContext, NodeTask, PreloadedDeletes, RowSet,
    ZoneBounds, ZoneSelection, ZoneSource, masks_for_indices,
};

use super::compute::RandomOutput;
use super::decode::unwrap_top_struct;
use super::key_match::{shift_row_set_left, shift_row_set_right};
use super::{ChunkDesc, FileEntry, RandomProbe, ResolvedWave};
use crate::probe::projection::ProbeOutput;

#[derive(Debug)]
struct PerColumnStructZoneSource {
    bounds: ZoneBounds,
    cols: FxHashMap<FieldOrdinal, (DType, Arc<dyn ZoneSource>)>,
}

impl ZoneSource for PerColumnStructZoneSource {
    fn zone_bounds(&self) -> ZoneBounds {
        self.bounds.clone()
    }

    fn eval_aggregates<'a>(
        &'a self,
        reqs: &'a [AggRequest],
        mask: &'a ZoneSelection,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Vec<Option<Scalar>>>>> {
        Box::pin(async move {
            let mut out = Vec::with_capacity(reqs.len());
            for req in reqs {
                let Some(col_id) = req.top_field_ordinal() else {
                    out.push(vec![None; mask.selected_count()]);
                    continue;
                };
                let Some((col_dtype, ev)) = self.cols.get(&col_id) else {
                    out.push(vec![None; mask.selected_count()]);
                    continue;
                };
                let root_req = AggRequest::root(col_dtype.clone(), req.func().clone());
                out.push(bound_values(ev, &root_req, mask, io).await?);
            }
            Ok(out)
        })
    }
}

type Values = Vec<Option<Scalar>>;

/// Both a chunk and a projected key column can provide an owned
/// statistics kernel. Leave asynchronous acquisition with the source.
async fn bound_values(
    source: &Arc<dyn ZoneSource>,
    request: &AggRequest,
    mask: &ZoneSelection,
    io: &mut IoContext<'_>,
) -> VortexResult<Values> {
    if let Some(job) = Arc::clone(source).resident_aggregates(std::slice::from_ref(request), mask) {
        let mut columns = io.compute(job).await?;
        return Ok(if columns.len() == 1 {
            columns.pop().unwrap_or_default()
        } else {
            Vec::new()
        });
    }
    source.eval_aggregate(request, mask, io).await
}

/// A cursor over one wave, movable without any I/O tasks. Each chunk is
/// visited once, even if its prerequisites complete synchronously.
#[derive(Debug)]
pub(super) struct Prerequisites {
    pub(super) wave: ResolvedWave,
    columns: Vec<FieldOrdinal>,
    primary_sort: Option<SortOrder>,
    file: usize,
    chunk: usize,
    column: usize,
    minima: Option<Values>,
    delete: usize,
    surviving: Option<RowSet>,
}

pub(super) enum Request {
    Deletes(Arc<dyn DeleteSource>, RowSet),
    Bounds(Arc<dyn ZoneSource>, AggRequest, ZoneSelection),
}

#[derive(Debug)]
pub(super) enum Pending {
    Deletes(NodeTask<RowSet>),
    Bounds(NodeTask<Values>, usize),
}

pub(super) enum Answer {
    Deletes(RowSet),
    Bounds(Values, usize),
}

impl Request {
    pub(super) fn start(self, scope: &IoScope) -> Pending {
        let child = Arc::new(scope.child());
        match self {
            Self::Deletes(source, rows) => {
                Pending::Deletes(NodeTask::for_probe(source, rows, child, |src, rows, io| {
                    src.fetch_deleted(rows, io)
                }))
            }
            Self::Bounds(source, req, mask) => {
                let count = mask.selected_count();
                Pending::Bounds(
                    NodeTask::for_probe(
                        Arc::new(()),
                        (source, req, mask),
                        child,
                        |_, (src, req, mask), io| Box::pin(bound_values(src, req, mask, io)),
                    ),
                    count,
                )
            }
        }
    }
}

impl Pending {
    pub(super) fn take_compute(&self) -> Option<crate::plan::FormatJob> {
        match self {
            Self::Deletes(task) => task.take_compute(),
            Self::Bounds(task, _) => task.take_compute(),
        }
    }

    pub(super) fn poll(&mut self, cx: &mut Context<'_>) -> Poll<VortexResult<Answer>> {
        match self {
            Self::Deletes(task) => task.poll(cx).map_ok(Answer::Deletes),
            Self::Bounds(task, count) => task
                .poll(cx)
                .map_ok(|values| Answer::Bounds(values, *count)),
        }
    }
}

impl Prerequisites {
    pub(super) fn new(
        wave: ResolvedWave,
        columns: Vec<FieldOrdinal>,
        primary_sort: Option<SortOrder>,
    ) -> Self {
        Self {
            wave,
            columns,
            primary_sort,
            file: 0,
            chunk: 0,
            column: 0,
            minima: None,
            delete: 0,
            surviving: None,
        }
    }

    /// The worker never constructs an I/O session. Its output either names
    /// the next format operation or retains a cursor for another CPU turn.
    pub(super) fn advance(
        mut self,
        mut files: Vec<FileEntry>,
        answer: Option<Answer>,
        projection: &ProbeOutput,
    ) -> VortexResult<RandomOutput> {
        if let Some(answer) = answer {
            self.apply(&mut files[self.file].chunks[self.chunk], answer)?;
        }
        // Bound even runs of empty files and entirely cached chunks.
        for _ in 0..128 {
            match &mut self.wave {
                ResolvedWave::Rows {
                    wave_len,
                    requests,
                    next,
                } if self.surviving.is_none() => {
                    let Some(first) = requests.get(*next) else {
                        let payload = RandomProbe::match_rows(&files, requests, projection)?;
                        return Ok(RandomOutput::Rows(files, *wave_len, payload));
                    };
                    self.file = first.file_idx;
                    self.chunk = first.chunk_idx;
                    // Requests are sorted by (file, chunk, row, ordinal).
                    *next += requests[*next..]
                        .iter()
                        .take_while(|row| first.same_chunk(row))
                        .count();
                }
                ResolvedWave::Keys(keys) => {
                    let Some(file) = files.get(self.file) else {
                        let candidates = RandomProbe::prune_keys(
                            &files,
                            &self.columns,
                            self.primary_sort,
                            keys,
                        )?;
                        return Ok(RandomOutput::Keys(files, keys.len(), candidates));
                    };
                    if self.chunk == file.chunks.len() {
                        self.file += 1;
                        self.chunk = 0;
                        continue;
                    }
                }
                ResolvedWave::Rows { .. } => {}
            }
            let chunk = &mut files[self.file].chunks[self.chunk];
            if let Some(request) = self.next_bound(chunk).or_else(|| self.next_delete(chunk)) {
                return Ok(RandomOutput::Request(files, self, request));
            }
            self.chunk += 1;
            self.column = 0;
            self.delete = 0;
            self.surviving = None;
        }
        Ok(RandomOutput::Continue(files, self))
    }

    fn apply(&mut self, chunk: &mut ChunkDesc, answer: Answer) -> VortexResult<()> {
        match answer {
            Answer::Deletes(deleted) => {
                let delta = chunk.deletes[self.delete].1;
                let len = chunk.local_range.end - chunk.local_range.start;
                let local = Self::local_rows(&deleted, delta, len);
                let rows = self
                    .surviving
                    .take()
                    .ok_or_else(|| vortex_err!("missing pending delete selection"))?;
                self.surviving = Some(rows.difference(&local));
                self.delete += 1;
            }
            Answer::Bounds(mut values, count) => {
                // Missing interior answers invalidate the whole column.
                if values.len() != count {
                    values = vec![None; count];
                } else {
                    for value in &mut values {
                        if value.as_ref().is_some_and(Scalar::is_null) {
                            *value = None;
                        }
                    }
                }
                if let Some(minima) = self.minima.take() {
                    let pairs = minima.into_iter().zip(values).collect();
                    chunk
                        .cached_col_bounds
                        .insert(self.columns[self.column], pairs);
                    self.column += 1;
                } else {
                    self.minima = Some(values);
                }
            }
        }
        Ok(())
    }

    fn next_bound(&mut self, chunk: &mut ChunkDesc) -> Option<Request> {
        if self.column == self.columns.len() {
            return None;
        }
        // A single inherited zone may cover a much wider group. Use
        // column-local bounds only before caching the first ordinal.
        if self.column == 0
            && self.minima.is_none()
            && chunk.cached_col_bounds.is_empty()
            && chunk.zones.last().is_none_or(|(source, offset)| {
                let rows = chunk.local_range.end - chunk.local_range.start;
                source
                    .zone_bounds()
                    .overlapping(*offset..offset.saturating_add(rows))
                    .len()
                    == 1
            })
        {
            chunk.discover_column_zones(&self.columns);
        }
        let Some((source, delta)) = chunk.zones.last() else {
            self.column = self.columns.len();
            return None;
        };
        while let Some(&column) = self.columns.get(self.column) {
            if !chunk.cached_col_bounds.contains_key(&column) {
                let mask = chunk.zone_selection(&source.zone_bounds(), *delta);
                let count = mask.selected_count();
                if count == 0 {
                    self.column = self.columns.len();
                    return None;
                }
                let func = if self.minima.is_some() {
                    Max.bind(NumericalAggregateOpts::default())
                } else {
                    Min.bind(NumericalAggregateOpts::default())
                };
                if let Ok(req) = AggRequest::top_field(chunk.plan.dtype(), column, func) {
                    return Some(Request::Bounds(Arc::clone(source), req, mask));
                }
                self.minima = None;
                chunk
                    .cached_col_bounds
                    .insert(column, vec![(None, None); count]);
            }
            self.column += 1;
        }
        None
    }

    fn local_rows(rows: &RowSet, delta: u64, len: u64) -> RowSet {
        let window = RowSet::from_range(delta..delta.saturating_add(len));
        shift_row_set_left(&rows.intersect(&window), delta)
    }

    fn next_delete(&mut self, chunk: &mut ChunkDesc) -> Option<Request> {
        if chunk.deletes.is_empty() || chunk.resolved_deleted.is_some() {
            return None;
        }
        let len = chunk.local_range.end - chunk.local_range.start;
        let all = RowSet::from_range(0..len);
        let mut rows = self.surviving.take().unwrap_or_else(|| all.clone());
        while let Some((source, delta)) = chunk.deletes.get(self.delete) {
            if rows.is_empty() {
                break;
            }
            match source.preloaded() {
                PreloadedDeletes::Excluded(deleted) => {
                    rows = rows.difference(&Self::local_rows(deleted, *delta, len));
                }
                PreloadedDeletes::Included(keep) => {
                    rows = rows.intersect(&Self::local_rows(keep, *delta, len));
                }
                PreloadedDeletes::Lazy => {
                    let in_source = shift_row_set_right(&rows, *delta);
                    self.surviving = Some(rows);
                    return Some(Request::Deletes(Arc::clone(source), in_source));
                }
            }
            self.delete += 1;
        }
        chunk.resolved_deleted = Some(all.difference(&rows));
        None
    }
}

impl ChunkDesc {
    /// Cache entries follow selection order, even for a partition inherited
    /// from an ancestor spanning many terminal chunks.
    pub(super) fn zone_selection(&self, bounds: &ZoneBounds, delta: u64) -> ZoneSelection {
        let len = self.local_range.end - self.local_range.start;
        let rows = RowSet::from_range(delta..delta.saturating_add(len));
        ZoneSelection::new(bounds.len(), ZoneSet::touched(bounds, &rows))
    }

    fn discover_column_zones(&mut self, columns: &[FieldOrdinal]) {
        let Some(fields) = unwrap_top_struct(&self.plan) else {
            return;
        };
        let indices: Vec<_> = columns.iter().map(|c| c.0).collect();
        let masks = masks_for_indices(fields.dtype(), &indices);
        let Ok(fetched) = fields.field_plans(&masks) else {
            return;
        };
        let mut cols = FxHashMap::default();
        let mut common = None;
        for (index, plan) in fetched {
            if let Some((data, evidence)) = plan.zone_partition() {
                let bounds = evidence.zone_bounds();
                if bounds.covers_plan(&self.plan)
                    && bounds.covers_plan(data)
                    && common.as_ref().is_none_or(|b| b == &bounds)
                {
                    common.get_or_insert(bounds);
                    cols.insert(
                        FieldOrdinal(index),
                        (data.dtype().clone(), Arc::clone(evidence)),
                    );
                }
            }
        }
        if let Some(bounds) = common {
            self.zones
                .push((Arc::new(PerColumnStructZoneSource { bounds, cols }), 0));
        }
    }
}
