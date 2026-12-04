//! Iceberg v2/v3 `DeleteSource` implementations and v3 `initial-default` null-parent masking (`S3`).

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::future::BoxFuture;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_error::VortexResult;

use scandal::plan::{DeleteSource, IoCx, RowSet};

/// Iceberg positional `DeleteSource` supporting both pre-loaded `initial_mask` (0 I/O)
/// and lazy post-pruning `fetch_deleted` over sorted v2 positional delete lists.
#[derive(Debug)]
pub struct PosDeleteSource {
    initial: Option<RowSet>,
    sorted_positions: Vec<u64>,
    fetch_calls: Arc<AtomicUsize>,
}

impl PosDeleteSource {
    /// Creates a pre-loaded `PosDeleteSource` (e.g., from a Puffin DV) with 0 I/O.
    #[must_use]
    pub fn preloaded(mask: RowSet) -> Self {
        Self {
            initial: Some(mask),
            sorted_positions: Vec::new(),
            fetch_calls: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Creates a lazy `PosDeleteSource` backed by sorted v2 positional delete ordinals.
    #[must_use]
    pub fn lazy_sorted(mut sorted_positions: Vec<u64>, fetch_calls: Arc<AtomicUsize>) -> Self {
        sorted_positions.sort_unstable();
        sorted_positions.dedup();
        Self {
            initial: None,
            sorted_positions,
            fetch_calls,
        }
    }

    /// Returns how many times `fetch_deleted` was invoked.
    #[must_use]
    pub fn fetch_calls(&self) -> usize {
        self.fetch_calls.load(Ordering::Relaxed)
    }
}

impl DeleteSource for PosDeleteSource {
    fn initial_mask(&self) -> Option<&RowSet> {
        self.initial.as_ref()
    }

    fn fetch_deleted(
        &self,
        surviving: &RowSet,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<RowSet>> {
        self.fetch_calls.fetch_add(1, Ordering::Relaxed);
        let mut deleted = Vec::new();
        for r in surviving.to_runs_vec() {
            let start_idx = self.sorted_positions.partition_point(|&p| p < r.start);
            for &pos in &self.sorted_positions[start_idx..] {
                if pos >= r.end {
                    break;
                }
                deleted.push(pos);
            }
        }
        let out = RowSet::from_indices(deleted);
        Box::pin(async move { Ok(out) })
    }
}

/// Iceberg v3 `initial-default` null-parent masking (`S3`):
/// never emit non-null `initial-default` values inside `NULL` parent structs!
#[derive(Debug, Default)]
pub struct V3DefaultMasker;

impl V3DefaultMasker {
    /// Materializes `initial_default` for `len` rows, masked by `parent_validity`.
    #[must_use]
    pub fn materialize_i64(initial_default: i64, parent_validity: &[bool]) -> ArrayRef {
        let len = parent_validity.len();
        let values: Vec<i64> = vec![initial_default; len];
        let validity = Validity::from_iter(parent_validity.iter().copied());
        PrimitiveArray::new(vortex_buffer::Buffer::from(values), validity).into_array()
    }
}
