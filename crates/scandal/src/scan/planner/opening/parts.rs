//! Independent physical zone tables for a single proof input.
use std::ops::Range;
use std::sync::Arc;

use futures::{StreamExt, TryStreamExt, stream};
use vortex_array::expr::BoundExpression;
use vortex_error::VortexResult;

use crate::compile::ZoneStats;
use crate::compile::evidence::ZoneFacts;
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
    ) -> VortexResult<Option<Arc<ZoneFacts>>>
    where
        F: Fn(&'a T, IoScope) -> Fut,
        Fut: Future<Output = VortexResult<Option<Vec<ZoneStats>>>>,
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
        // Prefer facts that cost no transfer. Restore physical order for the
        // binding regardless of the order in which requests complete.
        pending.sort_by_key(|&i| !parts[i].resident);
        let width = self.width.min(pending.len());
        let mut decoded: Vec<_> = stream::iter(pending)
            .map(|i| {
                let part = &parts[i];
                let task = load(&part.table, io.child_scope());
                async move {
                    let stats = task.await?;
                    Ok::<_, vortex_error::VortexError>((part.rows.clone(), part.zone_rows, stats))
                }
            })
            .buffer_unordered(width)
            .try_collect()
            .await?;
        let input = input.clone();
        io.compute(move |_| {
            if let [(span, len, Some(table))] = &mut decoded[..]
                && *span == (0..rows)
                && *len > 0
                && rows.div_ceil(*len) == table.len() as u64
            {
                let bounds = ZoneBounds::Fixed {
                    rows_per_zone: *len,
                    row_count: rows,
                };
                let stats = table.drain(..).map(Some).collect();
                return Ok(Some(Arc::new(ZoneFacts::column(bounds, input, stats)?)));
            }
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
                for zone in table {
                    let end = cursor.saturating_add(len).min(span.end);
                    bounds.push(cursor..end);
                    stats.push(Some(zone));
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
            Ok(Some(Arc::new(ZoneFacts::column(
                ZoneBounds::Ragged(bounds.into()),
                input,
                stats,
            )?)))
        })
        .await
    }
}
