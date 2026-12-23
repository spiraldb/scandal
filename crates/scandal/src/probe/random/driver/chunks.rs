//! Resolve physical row addresses once per wave. A chunk retains its slot as
//! later waves fill in earlier gaps, so its delete, evidence and projection
//! caches stay attached to the same physical rows.

use std::collections::BTreeMap;
use std::sync::Arc;

use rustc_hash::FxHashMap;
use vortex_error::VortexResult;

use crate::plan::{
    DeleteSource, PartitionSequence, Plan, RowSet, RowSpan, SelectedPartition, ZoneSource,
};

use super::{ChunkDesc, ChunkRequest, RandomProbeWave, ResolvedWave, RowAddress};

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
            self.resolve(&RowSet::from_ranges(gaps))?;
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
        let child = part.partition_plan(None)?;
        let mut inner = child.as_ref();
        while let Plan::Zoned { data, .. }
        | Plan::Indexed { data, .. }
        | Plan::Visibility { data, .. } = inner
        {
            inner = data;
        }
        if matches!(inner, Plan::Concat(_)) && !inner.is_proven_empty() {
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
        let range = span.parent_row_range();
        match plan.as_ref() {
            Plan::Indexed { data, .. } => {
                self.visit(data, span, depth, rows, candidates, zones, deletes)?;
            }
            Plan::Zoned {
                data,
                zones: evidence,
            } => {
                let Some(evidence) = evidence
                    .partition(data)
                    .filter(|e| e.zone_bounds().covers_plan(data))
                else {
                    return self.visit(data, span, depth, rows, candidates, zones, deletes);
                };
                zones.push((Arc::clone(evidence), range.start));
                self.visit(data, span, depth, rows, candidates, zones, deletes)?;
                zones.pop();
            }
            Plan::Visibility {
                data,
                visibility: crate::plan::RowVisibility::Preloaded(restriction),
            } => {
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
            Plan::Visibility {
                data,
                visibility: crate::plan::RowVisibility::Deferred(source),
            } => {
                deletes.push((Arc::clone(source), range.start));
                self.visit(data, span, depth, rows, candidates, zones, deletes)?;
                deletes.pop();
            }
            Plan::Concat(sequence) if !plan.is_proven_empty() => {
                for part in sequence.selected(rows) {
                    let part = part?;
                    let child_span =
                        RowSpan::new(span.range_to_parent(part.parent_row_span.parent_row_range()));
                    let child = match sequence {
                        PartitionSequence::Stored(_) => part.partition_plan(None)?,
                        PartitionSequence::OnDemand(_) => self.resolve_deferred(
                            &part,
                            depth,
                            child_span.parent_row_range().start,
                        )?,
                    };
                    let local = candidates
                        .as_ref()
                        .map(|rows| part.parent_row_span.selection_to_local(rows));
                    self.visit(
                        &child,
                        child_span,
                        depth + 1,
                        &part.local_rows,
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

impl FileEntry {
    fn file_address(files: &[Self], total_rows: u64, addr: RowAddress) -> Option<(usize, u64)> {
        match addr {
            RowAddress::File {
                file_index,
                row_in_file,
            } => {
                let index = usize::try_from(file_index).ok()?;
                (row_in_file < files.get(index)?.row_count).then_some((index, row_in_file))
            }
            RowAddress::Global { row_in_table } => {
                if row_in_table >= total_rows {
                    return None;
                }
                // The first exclusive end beyond this row skips any empty files.
                let index =
                    files.partition_point(|f| f.global_row_start + f.row_count <= row_in_table);
                Some((index, row_in_table - files[index].global_row_start))
            }
        }
    }

    pub(super) fn resolve_wave_chunks(
        files: &mut [Self],
        total_rows: u64,
        wave: RandomProbeWave,
    ) -> VortexResult<ResolvedWave> {
        let addresses = match wave {
            RandomProbeWave::RowIds(addresses) => addresses,
            RandomProbeWave::Keys(keys) => {
                for file in files {
                    file.resolve_all()?;
                }
                return Ok(ResolvedWave::Keys(keys.into()));
            }
        };
        let wave_len = addresses.len();
        let mut by_file: FxHashMap<usize, Vec<(u64, u32)>> = FxHashMap::default();
        for (index, address) in (0..=u32::MAX).zip(addresses) {
            if let Some((file, row)) = Self::file_address(files, total_rows, address) {
                by_file.entry(file).or_default().push((row, index));
            }
        }

        let mut requests = Vec::with_capacity(wave_len);
        for (file_idx, rows) in by_file {
            let file = &mut files[file_idx];
            if !file.complete {
                let misses = rows
                    .iter()
                    .filter_map(|&(row, _)| file.span_at(row).is_none().then_some(row))
                    .collect();
                file.resolve(&RowSet::from_indices(misses)?)?;
            }
            for (row, request_idx) in rows {
                let Some(chunk_idx) = file.span_at(row).and_then(|span| span.chunk) else {
                    continue;
                };
                let chunk = &file.chunks[chunk_idx];
                let local_row = row - chunk.local_range.start;
                if chunk
                    .candidates
                    .as_ref()
                    .is_none_or(|rows| rows.contains(local_row))
                {
                    requests.push(ChunkRequest {
                        file_idx,
                        chunk_idx,
                        local_row,
                        request_idx,
                    });
                }
            }
        }
        requests.sort_unstable();
        Ok(ResolvedWave::Rows {
            wave_len,
            requests: requests.into(),
            next: 0,
        })
    }
}
