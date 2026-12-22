//! Bound the layout walk while preserving nested projection masks.

use vortex_array::dtype::DType;

use crate::kernel::morsel::ChunkSplits;
use crate::plan::{Field, FieldMask, FieldMaskExt, FieldOrdinal};

/// Fields worth visiting for natural cuts at one level of the physical schema.
/// An empty mask slice means unrestricted inspection within the field budget.
pub struct SplitFields<'a> {
    dtype: &'a DType,
    masks: &'a [FieldMask],
}

impl<'a> SplitFields<'a> {
    #[must_use]
    pub fn new(dtype: &'a DType, masks: &'a [FieldMask]) -> Self {
        let masks = if masks.iter().any(FieldMask::matches_all) {
            &[][..]
        } else {
            masks
        };
        Self { dtype, masks }
    }

    /// Explicit split columns take precedence. If no masks resolve, sample
    /// the leading fields as for a full-width scan.
    pub fn root(
        &self,
        fields: usize,
        columns: Option<&[FieldOrdinal]>,
    ) -> impl Iterator<Item = usize> {
        if let Some(cols) = columns.filter(|cols| !cols.is_empty()) {
            return Self::bounded(
                cols.iter()
                    .take(ChunkSplits::PROJECTED_FIELDS)
                    .map(|c| c.0)
                    .collect(),
                fields,
                0,
            );
        }
        Self::bounded(
            self.masks.resolve_struct_indices(self.dtype),
            fields,
            ChunkSplits::ALL_FIELDS,
        )
    }

    /// Unresolved masks inside a selected column never widen the walk.
    pub fn nested(&self, fields: usize) -> impl Iterator<Item = usize> {
        let fallback = if self.masks.is_empty() {
            ChunkSplits::PROJECTED_FIELDS
        } else {
            0
        };
        Self::bounded(
            self.masks.resolve_struct_indices(self.dtype),
            fields,
            fallback,
        )
    }

    fn bounded(
        selected: Vec<usize>,
        fields: usize,
        fallback: usize,
    ) -> impl Iterator<Item = usize> {
        let sample = if selected.is_empty() {
            fields.min(fallback)
        } else {
            0
        };
        selected
            .into_iter()
            .take(ChunkSplits::PROJECTED_FIELDS)
            .filter(move |&index| index < fields)
            .chain(0..sample)
    }

    /// Masks relative to a selected child. An explicitly selected split
    /// column need not appear in the output projection.
    #[must_use]
    pub fn field(&self, index: usize) -> Vec<FieldMask> {
        if !self.masks.is_empty()
            && let DType::Struct(fields, _) = self.dtype
            && let Some(name) = fields.field_name(index)
        {
            return self.masks.step(&Field::Name(name.clone()));
        }
        Vec::new()
    }

    /// Masks relative to the list's element domain.
    #[must_use]
    pub fn elements(&self) -> Vec<FieldMask> {
        self.masks.step(&Field::ElementType)
    }
}
