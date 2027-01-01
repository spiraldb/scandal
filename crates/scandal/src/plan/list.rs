//! Lists stored as where each begins and ends, and their elements. Both are plans like any
//! other, so whoever asks how long a list is reads no element, and whoever asks for the lists
//! of a few rows reads the elements of those.
use std::panic::Location;
use std::sync::Arc;

use vortex_array::dtype::{DType, Field, FieldMask, Nullability};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use super::{Cell, ColumnPlan, Fact, FieldMaskExt, FieldOrdinal, Shape};

impl ColumnPlan {
    /// Another way to open the same packed list. Reading this element field
    /// also supplies the list boundaries and any enclosing validity.
    pub fn with_list_levels(mut self, field: FieldOrdinal, source: Cell<Arc<Self>>) -> Self {
        self.facts.push(Fact::ListLevels(field, source));
        self
    }

    /// A single requested field can supply both boundaries and values in
    /// one read. Keep the default source for length-only and wider requests.
    pub(crate) fn list_levels(&self, masks: &[FieldMask]) -> Option<&Cell<Arc<Self>>> {
        if self.facts.is_empty() || masks.is_empty() || masks.iter().any(FieldMask::matches_all) {
            return None;
        }
        let element = self.dtype().as_list_element_opt()?;
        let requested = masks
            .step(&Field::ElementType)
            .resolve_struct_indices(element);
        let [only] = requested.as_slice() else {
            return None;
        };
        self.facts.iter().find_map(|fact| match fact {
            Fact::ListLevels(field, source) if field.0 == *only => Some(source),
            _ => None,
        })
    }

    /// Lists of the type `dtype`, none of them null: lists that can be null are these below
    /// [`ColumnPlan::nullable`].
    ///
    /// Without `sizes`, `offsets` has a row more than there are lists, does not decrease, and list
    /// `i` is the elements from offset `i` to offset `i + 1`. With `sizes`, both have a row for
    /// each list, which is the elements from its offset on for its size. Offsets and sizes are
    /// integers without nulls and count the rows of `elements`, which has exactly as many rows
    /// as it says and the type of an element. Declare page bounds on `elements` in element rows.
    #[track_caller]
    pub fn list(
        dtype: DType,
        offsets: Arc<Self>,
        elements: Arc<Self>,
        sizes: Option<Arc<Self>>,
    ) -> VortexResult<Self> {
        let at = Location::caller();
        let DType::List(element, Nullability::NonNullable) = &dtype else {
            vortex_bail!("lists of the type {dtype}, which is no list or is nullable, at {at}")
        };
        let counts = |plan: &Self| plan.dtype().is_int() && !plan.dtype().is_nullable();
        vortex_ensure!(
            counts(&offsets),
            "offsets of the type {} at {at}",
            offsets.dtype()
        );
        let rows = match &sizes {
            Some(sizes) => {
                vortex_ensure!(counts(sizes), "sizes of the type {} at {at}", sizes.dtype());
                vortex_ensure!(
                    sizes.rows() == offsets.rows(),
                    "{} sizes for {} offsets at {at}",
                    sizes.rows(),
                    offsets.rows()
                );
                offsets.rows()
            }
            None => offsets
                .rows()
                .checked_sub(1)
                .ok_or_else(|| vortex_err!("lists without an offset at {at}"))?,
        };
        elements.check_type(element, "the elements of a list")?;
        Ok(Self::new(
            rows,
            dtype,
            Shape::List {
                offsets,
                elements,
                sizes,
            },
        ))
    }
}
