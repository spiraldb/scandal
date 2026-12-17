//! Iceberg v2/v3 `DeleteSource` implementations and v3 `initial-default` null-parent masking (`S3`).

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::future::BoxFuture;
use vortex_array::ExecutionCtx;
use vortex_array::arrays::{ConstantArray, MaskedArray};
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_error::VortexResult;

use scandal::cache::{CanonicalFingerprint, PlanCacheIdentity};
use scandal::io::ObjectIdentity;
use scandal::plan::{DeleteSource, IoContext, RowSet};

/// Physical storage identity of an Iceberg v2 positional-delete file or v3 Puffin Deletion Vector blob.
///
/// Requires a non-empty version token on [`Self::object`] (`has_version_token()`) to participate in
/// KV caching; unversioned delete files fail closed (`cache_digest() == None`) so mutable paths can
/// never serve stale delete masks.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct DeleteFileIdentity {
    /// Storage object identity (`location` + version/ETag/size token).
    pub object: ObjectIdentity,
    /// Optional Puffin DV blob `(offset, length)` slice within `object` (`None` for whole-file v2
    /// positional delete files).
    pub blob_range: Option<(u64, u32)>,
}

impl DeleteFileIdentity {
    /// Creates a [`DeleteFileIdentity`] for a whole-object v2 positional-delete file.
    #[must_use]
    pub const fn whole_file(object: ObjectIdentity) -> Self {
        Self {
            object,
            blob_range: None,
        }
    }

    /// Creates a [`DeleteFileIdentity`] for an Iceberg v3 Puffin DV blob at `[offset..offset + length)`.
    #[must_use]
    pub const fn puffin_blob(object: ObjectIdentity, offset: u64, length: u32) -> Self {
        Self {
            object,
            blob_range: Some((offset, length)),
        }
    }

    /// Computes a deterministic 32-byte digest for this delete file/blob, returning `None`
    /// (fail-closed) if `object` lacks a non-empty version token.
    #[must_use]
    pub fn digest(&self) -> Option<[u8; 32]> {
        let mut extra = Vec::with_capacity(13);
        let row_range = match self.blob_range {
            None => {
                extra.push(0u8);
                0..0
            }
            Some((offset, length)) => {
                extra.push(1u8);
                extra.extend_from_slice(&offset.to_le_bytes());
                extra.extend_from_slice(&length.to_le_bytes());
                offset..offset.saturating_add(u64::from(length))
            }
        };
        let plan_id = PlanCacheIdentity::new("iceberg.delete", self.object.clone(), row_range)
            .with_extra(extra);
        if !plan_id.has_version_token() {
            return None;
        }
        Some(plan_id.fingerprint_bytes())
    }
}

#[derive(Clone, Debug)]
enum DeleteCacheOrigin {
    PreloadedRowSet,
    Files(Arc<[DeleteFileIdentity]>),
    Unidentifiable,
}

/// Iceberg positional `DeleteSource` supporting both pre-loaded `initial_mask` (0 I/O)
/// and deferred mask construction over resident, sorted v2 delete positions.
#[derive(Debug)]
pub struct PosDeleteSource {
    initial: Option<RowSet>,
    sorted_positions: Arc<[u64]>,
    fetch_calls: Arc<AtomicUsize>,
    cache_origin: DeleteCacheOrigin,
}

impl PosDeleteSource {
    /// Creates a pre-loaded `PosDeleteSource` (e.g., from an in-memory `RowSet` or Puffin DV) with 0 I/O.
    #[must_use]
    pub fn preloaded(mask: RowSet) -> Self {
        Self {
            initial: Some(mask),
            sorted_positions: Arc::default(),
            fetch_calls: Arc::new(AtomicUsize::new(0)),
            cache_origin: DeleteCacheOrigin::PreloadedRowSet,
        }
    }

    /// Stores v2 ordinals in memory. Only conversion to a row mask waits for pruning. Without
    /// attached file version metadata this fails closed with `cache_digest() == None` unless
    /// [`Self::with_delete_files`] or [`Self::with_unidentifiable`] is configured.
    #[must_use]
    pub fn from_positions(mut sorted_positions: Vec<u64>, fetch_calls: Arc<AtomicUsize>) -> Self {
        sorted_positions.sort_unstable();
        sorted_positions.dedup();
        Self {
            initial: None,
            sorted_positions: sorted_positions.into(),
            fetch_calls,
            cache_origin: DeleteCacheOrigin::Unidentifiable,
        }
    }

    /// Attaches one or more physical [`DeleteFileIdentity`] descriptors (e.g. v2 positional delete
    /// files or a v3 Puffin DV blob). If `files` is empty or any entry lacks a version token,
    /// [`DeleteSource::cache_digest`] fails closed (`None`).
    #[must_use]
    pub fn with_delete_files(
        mut self,
        files: impl IntoIterator<Item = DeleteFileIdentity>,
    ) -> Self {
        let collected: Vec<DeleteFileIdentity> = files.into_iter().collect();
        self.cache_origin = if collected.is_empty() {
            DeleteCacheOrigin::Unidentifiable
        } else {
            DeleteCacheOrigin::Files(Arc::from(collected))
        };
        self
    }

    /// Explicitly marks this delete source as unidentifiable so [`DeleteSource::cache_digest`]
    /// fails closed (`None`).
    #[must_use]
    pub fn with_unidentifiable(mut self) -> Self {
        self.cache_origin = DeleteCacheOrigin::Unidentifiable;
        self
    }

    /// Returns how many times `fetch_deleted` was invoked.
    #[must_use]
    pub fn fetch_calls(&self) -> usize {
        self.fetch_calls.load(Ordering::Relaxed)
    }
}

impl DeleteSource for PosDeleteSource {
    fn preloaded(&self) -> scandal::plan::PreloadedDeletes<'_> {
        match &self.initial {
            Some(mask) => scandal::plan::PreloadedDeletes::Excluded(mask),
            None => scandal::plan::PreloadedDeletes::Lazy,
        }
    }

    fn fetch_deleted(
        &self,
        surviving: &RowSet,
        io: &mut IoContext<'_>,
    ) -> BoxFuture<'_, VortexResult<RowSet>> {
        self.fetch_calls.fetch_add(1, Ordering::Relaxed);
        let positions = Arc::clone(&self.sorted_positions);
        let surviving = surviving.clone();
        Box::pin(io.compute(move |_| {
            let mut deleted = Vec::new();
            for r in surviving.to_runs_vec() {
                let start_idx = positions.partition_point(|&p| p < r.start);
                for &pos in &positions[start_idx..] {
                    if pos >= r.end {
                        break;
                    }
                    deleted.push(pos);
                }
            }
            RowSet::from_indices(deleted)
        }))
    }

    fn cache_digest(&self) -> Option<[u8; 32]> {
        match &self.cache_origin {
            DeleteCacheOrigin::Unidentifiable => None,
            DeleteCacheOrigin::PreloadedRowSet => {
                let mask = self.initial.as_ref()?;
                Some(CanonicalFingerprint::delete_rowset_digest(mask, false))
            }
            DeleteCacheOrigin::Files(files) => {
                let mut iter = files.iter();
                let first = iter.next()?.digest()?;
                let mut acc = PlanCacheIdentity::new(
                    "iceberg.pos_deletes",
                    ObjectIdentity::immutable("iceberg://pos_deletes", "v1"),
                    0..u64::try_from(files.len()).unwrap_or(u64::MAX),
                )
                .with_delete_digest(first);
                for f in iter {
                    acc = acc.with_delete_digest(f.digest()?);
                }
                if let Some(mask) = &self.initial {
                    acc = acc.with_delete_digest(CanonicalFingerprint::delete_rowset_digest(
                        mask, false,
                    ));
                }
                Some(acc.fingerprint_bytes())
            }
        }
    }
}

/// Iceberg v3 `initial-default` null-parent masking (`S3`):
/// never emit non-null `initial-default` values inside `NULL` parent structs!
#[derive(Debug, Default)]
pub struct V3DefaultMasker;

impl V3DefaultMasker {
    /// Materializes `initial_default` for `len` rows, masked by `parent_validity`.
    pub fn materialize_i64(
        initial_default: i64,
        parent_validity: &[bool],
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let values =
            ConstantArray::new(Scalar::from(initial_default), parent_validity.len()).into_array();
        let validity = Validity::from_iter(parent_validity.iter().copied());
        Ok(MaskedArray::try_new(values, validity, ctx)?.into_array())
    }

    /// Materializes `initial_default` for `parent_validity.len()` rows, masked by `parent_validity`.
    pub fn materialize_default(
        initial_default: &Scalar,
        parent_validity: &[bool],
    ) -> VortexResult<ArrayRef> {
        scandal::plan::SchemaEvolution::mask_default_for_parent(initial_default, parent_validity)
    }
}
