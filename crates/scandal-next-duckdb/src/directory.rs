//! The row groups of a table, one metadata block after the other.
//!
//! A block names its successor, but the stream goes on into what other tables wrote, so only the parser
//! knows where the directory ends. Each block has a cell with the row groups that it completes and the
//! cell of the next block. No block is parsed twice, apart from the row group that is cut by its end.

use std::sync::Arc;

use scandal_duckdb_format::catalog::DirectoryCursor;
use scandal_duckdb_format::deser::MetaReadError;
use scandal_duckdb_format::{DuckDbRowGroupMeta, DuckDbTableMeta, MetaBlockPointer};
use scandal_next::plan::{Cell, Need, Step};
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;

use crate::blocks::Blocks;

/// What one block of the directory adds.
pub(crate) struct Part {
    pub groups: Vec<DuckDbRowGroupMeta>,
    pub block: (i64, Arc<ByteBuffer>),
    pub next: Option<Cell<Part>>,
}

/// Where the parser stopped.
#[derive(Clone)]
struct Stop {
    blocks: Arc<Blocks>,
    /// Without its row groups.
    table: Arc<DuckDbTableMeta>,
    cursor: DirectoryCursor,
    /// Blocks from the cursor on.
    held: Vec<(i64, Arc<ByteBuffer>)>,
    /// Blocks so far.
    read: usize,
}

/// The first part.
pub(crate) fn first(blocks: Arc<Blocks>, table: Arc<DuckDbTableMeta>) -> VortexResult<Option<Cell<Part>>> {
    let start = table.table_pointer;
    let mut cursor = DirectoryCursor::default();
    cursor.defer_deletes = true;
    let stop = Stop { blocks, table, cursor, held: vec![], read: 0 };
    MetaBlockPointer::is_valid(&start).then(|| part(stop, start.block_id(), 0)).transpose()
}

/// Goes on with block `id`, after which `more` are expected.
fn part(stop: Stop, id: i64, more: usize) -> VortexResult<Cell<Part>> {
    let likely = stop.blocks.after(id).take(more).map(|id| stop.blocks.need(id)).collect::<VortexResult<_>>()?;
    let input: Vec<Need> = vec![stop.blocks.need(id)?];
    Ok(Cell::with_likely(input, likely, move |inputs| {
        let mut stop = stop.clone();
        let block = (id, inputs.value::<ByteBuffer>(0));
        stop.held.push(block.clone());
        stop.read += 1;
        let store = stop.blocks.store();
        for (id, block) in &stop.held {
            store.insert(*id, block.as_ref().clone().into_bytes());
        }
        let mut groups = vec![];
        let next = match stop.cursor.read_groups(stop.table.table_pointer, &stop.table.columns, &store, &mut groups) {
            Ok(()) => None,
            Err(MetaReadError::Corrupt(error)) => return Err(error),
            Err(MetaReadError::NeedBlock(missing)) => {
                // Until the size of a row group is known, as many as there were.
                let more = stop.cursor.blocks_left(&store).map_or(stop.read, |left| left.saturating_sub(1));
                let from = stop.held.iter().position(|(id, _)| Some(*id) == stop.cursor.block());
                stop.held.drain(..from.unwrap_or(0));
                Some(part(stop, missing, more)?)
            }
        };
        let pointers: usize = groups.iter().map(|group| group.column_pointers.len()).sum();
        let weight = groups.len() * size_of::<DuckDbRowGroupMeta>() + pointers * size_of::<MetaBlockPointer>();
        Ok(Step::Ready(Part { groups, block, next }, weight))
    }))
}
