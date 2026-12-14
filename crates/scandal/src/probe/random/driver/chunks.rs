//! Resolve physical row addresses once per wave. A chunk retains its slot as
//! later waves fill in earlier gaps, so its delete, evidence and projection
//! caches stay attached to the same physical rows.

use std::collections::BTreeMap;
use std::sync::Arc;

use rustc_hash::FxHashMap;
use vortex_error::VortexResult;

use crate::plan::{
    DeleteSource, Plan, RowSequence, RowSet, RowSpan, SelectedPartition, ZoneSource,
};

use super::{ChunkDesc, RandomProbe, RandomProbeWave, RowAddress};

#[derive(Debug)]
struct ResolvedSpan {
    end: u64,
    /// A pruned partition still occupies its physical span.
    chunk: Option<usize>,
}

#[derive(Debug)]
pub(super) struct FileEntry {
    pub(super) root: Arc<Plan>,
    global_row_start: u64,
    row_count: u64,
    spans: BTreeMap<u64, ResolvedSpan>,
    /// Deferred subtrees keyed by sequence depth and file-relative start.
    /// Nonempty siblings are disjoint, but a child can start at its parent's origin.
    subtrees: FxHashMap<(usize, u64), Arc<Plan>>,
    pub(super) chunks: Vec<ChunkDesc>,
    complete: bool,
}

impl FileEntry {
    pub(super) fn new(root: Arc<Plan>, global_row_start: u64, row_count: u64) -> Self {
        Self {
            root,
            global_row_start,
            row_count,
            spans: BTreeMap::new(),
            subtrees: FxHashMap::default(),
            chunks: Vec::new(),
            complete: row_count == 0,
        }
    }

    fn span_at(&self, row: u64) -> Option<&ResolvedSpan> {
        let (_, span) = self.spans.range(..=row).next_back()?;
        (row < span.end).then_some(span)
    }

    pub(super) fn physical_order(&self) -> impl Iterator<Item = usize> + '_ {
        self.spans.values().filter_map(|span| span.chunk)
    }

    fn resolve_all(&mut self) -> VortexResult<()> {
        if !self.complete {
            let mut gaps = Vec::new();
            let mut cursor = 0;
            for (&start, span) in &self.spans {
                if cursor < start {
                    gaps.push(cursor..start);
                }
                cursor = span.end;
            }
            if cursor < self.row_count {
                gaps.push(cursor..self.row_count);
            }
            self.resolve(&RowSet::from_sorted_disjoint_runs(gaps))?;
            self.subtrees = FxHashMap::default();
            self.complete = true;
        }
        Ok(())
    }

    fn resolve(&mut self, rows: &RowSet) -> VortexResult<()> {
        if !rows.is_empty() {
            self.visit(
                &Arc::clone(&self.root),
                RowSpan::new(0..self.row_count),
                0,
                rows,
                None,
                &mut Vec::new(),
                &mut Vec::new(),
            )?;
        }
        Ok(())
    }

    fn resolve_deferred(
        &mut self,
        part: &SelectedPartition<'_>,
        depth: usize,
        start: u64,
    ) -> VortexResult<Arc<Plan>> {
        let key = (depth, start);
        if let Some(child) = self.subtrees.get(&key) {
            return Ok(Arc::clone(child));
        }

        // Terminal plans and pruned spans already live in `spans`. Cache the
        // entire subtree for siblings so traversal replays all ancestor offsets.
        let child = part.materialize(None)?;
        let mut inner = child.as_ref();
        while let Plan::Zoned { data, .. }
        | Plan::Indexed { data, .. }
        | Plan::WithFileMetadata { data, .. }
        | Plan::Selected { data, .. }
        | Plan::Deleted { data, .. } = inner
        {
            inner = data;
        }
        if matches!(inner, Plan::RowSequence(_)) && !inner.is_proven_empty() {
            self.subtrees.insert(key, Arc::clone(&child));
        }
        Ok(child)
    }

    /// `span` is file-relative, `rows` is local to this node. Keep each
    /// ancestor's origin until we reach the terminal chunk.
    #[allow(clippy::too_many_arguments)]
    fn visit(
        &mut self,
        plan: &Arc<Plan>,
        span: RowSpan,
        depth: usize,
        rows: &RowSet,
        candidates: Option<RowSet>,
        zones: &mut Vec<(Arc<dyn ZoneSource>, u64)>,
        deletes: &mut Vec<(Arc<dyn DeleteSource>, u64)>,
    ) -> VortexResult<()> {
        let range = span.rows();
        match plan.as_ref() {
            Plan::WithFileMetadata { data, .. } | Plan::Indexed { data, .. } => {
                self.visit(data, span, depth, rows, candidates, zones, deletes)?;
            }
            Plan::Zoned {
                data,
                zones: evidence,
            } => {
                if !evidence.zone_bounds().covers_plan(data) {
                    return self.visit(data, span, depth, rows, candidates, zones, deletes);
                }
                zones.push((Arc::clone(evidence), range.start));
                self.visit(data, span, depth, rows, candidates, zones, deletes)?;
                zones.pop();
            }
            Plan::Selected { data, restriction } => {
                let count = restriction.validate(data)?;
                let current = candidates.unwrap_or_else(|| RowSet::from_range(0..count));
                let candidates = restriction.apply(&current);
                // The wave determines which children to open. The chunk cache
                // must retain every candidate for subsequent waves.
                let requested = rows.intersect(&candidates);
                if !requested.is_empty() {
                    self.visit(
                        data,
                        span,
                        depth,
                        &requested,
                        Some(candidates),
                        zones,
                        deletes,
                    )?;
                }
            }
            Plan::Deleted {
                data,
                deletes: source,
            } => {
                deletes.push((Arc::clone(source), range.start));
                self.visit(data, span, depth, rows, candidates, zones, deletes)?;
                deletes.pop();
            }
            Plan::RowSequence(sequence) if !plan.is_proven_empty() => {
                for part in sequence.selected(rows) {
                    let part = part?;
                    let child_span = RowSpan::new(span.to_parent(part.span.rows()));
                    let child = match sequence {
                        RowSequence::Stored(_) => part.materialize(None)?,
                        RowSequence::OnDemand(_) => {
                            self.resolve_deferred(&part, depth, child_span.rows().start)?
                        }
                    };
                    let local = candidates
                        .as_ref()
                        .map(|rows| part.span.local_selection(rows));
                    self.visit(
                        &child,
                        child_span,
                        depth + 1,
                        &part.rows,
                        local,
                        zones,
                        deletes,
                    )?;
                }
            }
            _ => {
                let chunk = (!plan.is_proven_empty()).then(|| {
                    let index = self.chunks.len();
                    self.chunks.push(ChunkDesc {
                        local_range: range.clone(),
                        plan: Arc::clone(plan),
                        zones: zones
                            .iter()
                            .map(|(z, base)| (Arc::clone(z), range.start - base))
                            .collect(),
                        deletes: deletes
                            .iter()
                            .map(|(d, base)| (Arc::clone(d), range.start - base))
                            .collect(),
                        cached_col_bounds: FxHashMap::default(),
                        resolved_deleted: None,
                        candidates,
                    });
                    index
                });
                self.spans.insert(
                    range.start,
                    ResolvedSpan {
                        end: range.end,
                        chunk,
                    },
                );
                if range == (0..self.row_count) {
                    self.complete = true;
                }
            }
        }
        Ok(())
    }
}

impl RandomProbe {
    fn file_address(&self, addr: RowAddress) -> Option<(usize, u64)> {
        if addr.is_global() {
            if addr.local_row >= self.total_rows {
                return None;
            }
            let index = self
                .files
                .partition_point(|f| f.global_row_start + f.row_count <= addr.local_row);
            Some((index, addr.local_row - self.files[index].global_row_start))
        } else {
            let index = usize::try_from(addr.file_idx).ok()?;
            (addr.local_row < self.files.get(index)?.row_count).then_some((index, addr.local_row))
        }
    }

    pub(super) fn resolve_wave_chunks(&mut self, wave: &RandomProbeWave) -> VortexResult<()> {
        match wave {
            RandomProbeWave::RowIds(addrs) => {
                if self.files.len() == 1 && self.files[0].complete {
                    return Ok(());
                }
                let mut misses: FxHashMap<usize, Vec<u64>> = FxHashMap::default();
                for &addr in addrs {
                    if let Some((fi, row)) = self.file_address(addr)
                        && !self.files[fi].complete
                        && self.files[fi].span_at(row).is_none()
                    {
                        misses.entry(fi).or_default().push(row);
                    }
                }
                for (fi, rows) in misses {
                    self.files[fi].resolve(&RowSet::from_indices(rows))?;
                }
            }
            RandomProbeWave::Keys(_) if self.key_schema.is_some() => {
                for file in &mut self.files {
                    file.resolve_all()?;
                }
            }
            RandomProbeWave::Keys(_) => {}
        }
        Ok(())
    }

    pub(super) fn resolve_row_address(&self, addr: RowAddress) -> Option<(usize, usize, u64)> {
        let (fi, row) = self.file_address(addr)?;
        let file = &self.files[fi];
        let ci = if file.complete
            && file.chunks.len() == 1
            && file.chunks[0].local_range == (0..file.row_count)
        {
            0
        } else {
            file.span_at(row)?.chunk?
        };
        let chunk = &file.chunks[ci];
        let local = row - chunk.local_range.start;
        if chunk
            .candidates
            .as_ref()
            .is_some_and(|rows| !rows.contains(local))
            || chunk
                .resolved_deleted
                .as_ref()
                .is_some_and(|del| del.contains(local))
        {
            return None;
        }
        Some((fi, ci, local))
    }
}
