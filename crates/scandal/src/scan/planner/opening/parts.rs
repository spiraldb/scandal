//! Independent physical zone tables for a single proof input.
use std::ops::Range;
use std::sync::Arc;

use futures::{StreamExt, TryStreamExt, stream};
use vortex_array::VortexSessionExecute;
use vortex_array::expr::BoundExpression;
use vortex_error::VortexResult;
use vortex_session::VortexSession;

use crate::compile::evidence::{ProofColumn, ZoneFacts, ZoneTable};
use crate::io::IoScope;
use crate::plan::{IoContext, RowSet, ZoneBounds};
use crate::scan::EvidencePolicy;

/// A physical statistics table covering a contiguous range of the input.
pub struct ZonePart<T> {
    pub rows: Range<u64>,
    pub zone_rows: u64,
    pub resident: bool,
    pub table: T,
}

/// Only ranges that still contain candidates can require more evidence.
pub struct ZoneDemand<'a> {
    pub(super) session: &'a VortexSession,
    pub(super) live: &'a RowSet,
    pub(super) policy: EvidencePolicy,
    pub(super) width: usize,
}

impl ZoneDemand<'_> {
    /// Acquire independent native tables with bounded fan-out. Preserve
    /// unknown gaps in the original coordinates, even for skipped chunks.
    pub async fn resolve<'a, T, F, Fut>(
        &self,
        rows: u64,
        input: &BoundExpression,
        parts: &'a [ZonePart<T>],
        io: &mut IoContext<'_>,
        load: F,
    ) -> VortexResult<Option<ProofColumn>>
    where
        F: Fn(&'a T, IoScope) -> Fut,
        Fut: Future<Output = VortexResult<Option<Arc<dyn ZoneTable>>>>,
    {
        let mut pending = (0..parts.len())
            .filter(|&i| {
                let part = &parts[i];
                (part.resident || self.policy != EvidencePolicy::SkipOptionalEvidence)
                    && self.live.overlaps_range(part.rows.clone())
            })
            .collect::<Vec<_>>();
        if pending.is_empty() {
            return Ok(None);
        }
        // A complete native table has the final coordinates already.
        // Bind its shared facts without scheduling a merge or cloning rows.
        if let [idx] = pending.as_slice() {
            let part = &parts[*idx];
            if part.rows == (0..rows) && part.zone_rows != 0 {
                let Some(table) = load(&part.table, io.child_scope()).await? else {
                    return Ok(None);
                };
                if rows.div_ceil(part.zone_rows) != table.zones() as u64 {
                    return Ok(None);
                }
                let bounds = ZoneBounds::Fixed {
                    rows_per_zone: part.zone_rows,
                    row_count: rows,
                };
                return Ok(Some(ProofColumn::Table {
                    bounds,
                    input: input.clone(),
                    table,
                }));
            }
        }
        // Prefer facts that cost no transfer. Restore physical order for the
        // binding regardless of the order in which requests complete.
        pending.sort_by_key(|&i| !parts[i].resident);
        let width = self.width.min(pending.len());
        let mut decoded: Vec<_> = stream::iter(pending)
            .map(|i| {
                let part = &parts[i];
                let task = load(&part.table, io.child_scope());
                let io = &*io;
                async move {
                    let stats = if let Some(table) = task.await? {
                        let session = self.session.clone();
                        Some(
                            io.compute(move |_| table.stats(&mut session.create_execution_ctx()))
                                .await?,
                        )
                    } else {
                        None
                    };
                    Ok::<_, vortex_error::VortexError>((part.rows.clone(), part.zone_rows, stats))
                }
            })
            .buffer_unordered(width)
            .try_collect()
            .await?;
        let input = input.clone();
        io.compute(move |_| {
            decoded.sort_by_key(|(span, _, _)| span.start);
            let mut cursor = 0;
            let mut bounds = Vec::new();
            let mut stats = Vec::new();
            for (span, len, table) in decoded {
                let Some(table) = table else { continue };
                if span.is_empty()
                    || span.start < cursor
                    || span.end > rows
                    || len == 0
                    || (span.end - span.start).div_ceil(len) != table.len() as u64
                {
                    return Ok(None);
                }
                if span.start > cursor {
                    bounds.push(cursor..span.start);
                    stats.push(None);
                }
                cursor = span.start;
                for zone in table.iter() {
                    let end = cursor.saturating_add(len).min(span.end);
                    bounds.push(cursor..end);
                    stats.push(zone.clone());
                    cursor = end;
                }
            }
            if stats.is_empty() {
                return Ok(None);
            }
            if cursor < rows {
                bounds.push(cursor..rows);
                stats.push(None);
            }
            Ok(Some(ProofColumn::Facts(Arc::new(ZoneFacts::column(
                ZoneBounds::Ragged(bounds.into()),
                input,
                stats,
            )?))))
        })
        .await
    }
}
