use std::sync::Arc;

use super::{LinkEstimate, TopK};
use crate::link::Estimate;
use crate::plan::{Plan, Shape};

// A first group above the struct or a first block below it.
fn sample<const R: bool>(plan: &Arc<Plan<R>>) -> Option<(u128, Arc<Plan<R>>)> {
    // A catalog can wrap a whole file in another concat.
    let mut node = Arc::clone(plan);
    let mut blocks = 1u128;
    while let Shape::Concat { row_ends, .. } = node.shape() {
        blocks = blocks.checked_mul(row_ends.len() as u128)?;
        node = node.get(0).ok()?;
    }
    Some((blocks, node))
}

impl TopK {
    /// Whether fetching the deferred fields by winner address pays for a
    /// second pass. Only the layout already available to the scan counts.
    pub fn worth_fetching(
        plan: &Arc<Plan>,
        files: usize,
        link: LinkEstimate,
        k: usize,
        deferred: &[usize],
    ) -> bool {
        // The sort must choose its schema before it consumes the first row.
        // Sample only the already open file and first group. No optional
        // indexes. Charge each winner a different block in every column.
        let mut file = Arc::clone(plan);
        if files > 1 {
            let Ok(first) = file.get(0) else {
                return false;
            };
            let Shape::Unopened(cell) = first.shape() else {
                return false;
            };
            let Some(root) = cell.resident() else {
                return false;
            };
            file = Arc::clone(root);
        }
        let Some((groups, group)) = sample(&file) else {
            return false;
        };
        let mut saved = 0u128;
        for &field in deferred {
            let Ok(column) = group.field(field) else {
                continue;
            };
            let Some((blocks, block)) = sample(&column) else {
                continue;
            };
            let total = files as u128 * groups * blocks;
            let bytes = block.coarse_bytes().unwrap_or(0) as u128;
            saved += total.saturating_sub(k as u128) * bytes;
        }
        // The address travels with every candidate. Hydration exposes
        // a data wave and, for a directory, potentially a footer wave.
        let estimate = Estimate {
            latency_ns: link.latency_ns,
            bytes_per_s: link.bytes_per_s,
        };
        let positions = files as u128 * u128::from(file.rows()) * size_of::<u64>() as u128;
        estimate.cost_ns(saved as f64, 0., 0, 0.)
            > estimate.cost_ns(positions as f64, 1. + f64::from(files > 1), 0, 0.)
    }
}
