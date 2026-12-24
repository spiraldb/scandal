//! Independent physical zone tables for a single proof input.

use std::ops::Range;
use std::sync::Arc;

use scandal::compile::evidence::{ProofColumn, ZoneFacts, ZoneTable};
use scandal::format::ZoneDemand;
use scandal::io::IoScope;
use scandal::operator::scan::EvidencePolicy;
use scandal::plan::{IoContext, ZoneBounds};
use vortex_array::VortexSessionExecute;
use vortex_array::expr::BoundExpression;
use vortex_error::VortexResult;

/// A physical statistics table covering a contiguous range of the input.
pub(crate) struct ZonePart<T> {
    pub(crate) rows: Range<u64>,
    pub(crate) zone_rows: u64,
    pub(crate) resident: bool,
    pub(crate) table: T,
}

/// Acquire independent native tables with bounded fan-out. Preserve
/// unknown gaps in the original coordinates, even for skipped chunks.
pub(crate) async fn resolve_zone_parts<'a, T, F, Fut>(
    demand: &ZoneDemand<'_>,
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
            (part.resident || demand.policy() != EvidencePolicy::SkipOptionalEvidence)
                && demand.live().overlaps_range(part.rows.clone())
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
    let width = demand.width().min(pending.len());
    let session = demand.session();
    let mut decoded: Vec<_> = IoContext::try_collect_children(pending, width, |i| {
        let part = &parts[i];
        let task = load(&part.table, io.child_scope());
        let io = &*io;
        let session = session.clone();
        async move {
            let stats = if let Some(table) = task.await? {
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
