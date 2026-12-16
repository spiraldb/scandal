//! The rows that describe a list and the positions its values occupy are
//! different domains. Keep a view's order and multiplicity until assembly.

use crate::kernel::row_set::RowSetRepr;
use std::ops::Range;
use std::sync::Arc;

use vortex_array::arrays::{ListArray, ListViewArray, PrimitiveArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::BitBuffer;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use super::{Plan, RowSet};

/// How parent rows address the elements of a [list](Plan::List).
/// The same shape describes layout children and their decoded arrays.
#[derive(Clone, Debug)]
pub enum ListMapping<T = Arc<Plan>> {
    /// N+1 monotone boundaries. Parent `i` owns `offsets[i]..offsets[i+1]`.
    Offsets(T),
    /// N independent intervals. Intervals may overlap or occur in any order.
    Views { offsets: T, sizes: T },
}

impl<T> ListMapping<T> {
    #[must_use]
    pub fn offsets(&self) -> &T {
        match self {
            Self::Offsets(offsets) | Self::Views { offsets, .. } => offsets,
        }
    }

    #[must_use]
    pub fn sizes(&self) -> Option<&T> {
        match self {
            Self::Offsets(_) => None,
            Self::Views { sizes, .. } => Some(sizes),
        }
    }

    pub fn columns(&self) -> impl Iterator<Item = &T> {
        std::iter::once(self.offsets()).chain(self.sizes())
    }

    pub(crate) fn try_map<U>(
        &self,
        mut f: impl FnMut(&T) -> VortexResult<U>,
    ) -> VortexResult<ListMapping<U>> {
        Ok(match self {
            Self::Offsets(offsets) => ListMapping::Offsets(f(offsets)?),
            Self::Views { offsets, sizes } => ListMapping::Views {
                offsets: f(offsets)?,
                sizes: f(sizes)?,
            },
        })
    }
}

impl ListMapping<ArrayRef> {
    pub(crate) fn assemble(
        self,
        elements: ArrayRef,
        validity: Validity,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        match self {
            Self::Offsets(offsets) => {
                ListArray::try_new(elements, offsets, validity, ctx).map(IntoArray::into_array)
            }
            Self::Views { offsets, sizes } => {
                ListViewArray::try_new(elements, offsets, sizes, validity, ctx)
                    .map(IntoArray::into_array)
            }
        }
    }
}

/// The selected positions of all parent metadata columns, in physical order.
pub(crate) struct ListSelection {
    pub(crate) parents: RowSet,
    pub(crate) offsets: RowSet,
}

impl ListMapping {
    pub(crate) fn select(&self, rows: &RowSet, row_count: u64) -> VortexResult<ListSelection> {
        let parents = if rows.bounds().is_some_and(|r| r.end > row_count) {
            rows.intersect(&RowSet::from_range(0..row_count))
        } else {
            rows.clone()
        };
        let offsets = match self {
            Self::Views { .. } => parents.clone(),
            Self::Offsets(_) => {
                vortex_ensure!(
                    parents.bounds().is_none_or(|b| b.end < u64::MAX),
                    "List offset endpoint overflow"
                );
                match parents.repr() {
                    RowSetRepr::Range(run) => RowSet::from_range(run.start..run.end + 1),
                    _ => RowSet::from_ranges(
                        parents
                            .to_runs_vec()
                            .into_iter()
                            .map(|r| r.start..r.end + 1),
                    ),
                }
            }
        };
        Ok(ListSelection { parents, offsets })
    }
}

impl ListSelection {
    /// Walk the packed metadata exactly once. A missing parent between runs
    /// costs a single trailing boundary, regardless of the gap's width.
    pub(crate) fn for_each_span(
        &self,
        offsets: &ArrayRef,
        sizes: Option<&ArrayRef>,
        valid: Option<&BitBuffer>,
        element_count: u64,
        ctx: &mut ExecutionCtx,
        mut visit: impl FnMut(u64, Option<Range<u64>>),
    ) -> VortexResult<()> {
        let mut indices = |array: &ArrayRef, count: u64| {
            vortex_ensure!(
                array.dtype().is_int()
                    && !array.dtype().is_nullable()
                    && array.len() as u64 == count,
                "Expected {count} non-nullable integer list indices, got {} of type {}",
                array.len(),
                array.dtype()
            );
            array
                .clone()
                .cast(DType::Primitive(PType::U64, Nullability::NonNullable))?
                .execute::<PrimitiveArray>(ctx)
        };
        let offsets = indices(offsets, self.offsets.len())?;
        let offsets = offsets.as_slice::<u64>();
        let sizes = sizes.map(|a| indices(a, self.parents.len())).transpose()?;
        let sizes = sizes.as_ref().map(|s| s.as_slice::<u64>());
        vortex_ensure!(
            valid.is_none_or(|v| v.len() as u64 == self.parents.len()),
            "List validity length mismatch"
        );

        let runs = self.parents.to_runs_vec();
        let extra = if sizes.is_none() { runs.len() } else { 0 };
        vortex_ensure!(
            offsets.len().checked_sub(extra).map(|n| n as u64) == Some(self.parents.len()),
            "List boundary count mismatch"
        );
        let mut pos = 0;
        let mut boundary = 0;
        for run in runs {
            for parent in run {
                if valid.is_some_and(|v| !v.value(pos)) {
                    visit(parent, None);
                } else {
                    let start = offsets[boundary];
                    let (start, end) = match sizes {
                        Some(sizes) => (
                            start,
                            start.checked_add(sizes[pos]).ok_or_else(|| {
                                vortex_err!("List view endpoint overflow at parent {parent}")
                            })?,
                        ),
                        None => (start, offsets[boundary + 1]),
                    };
                    vortex_ensure!(
                        start <= end && end <= element_count,
                        "Invalid list span {start}..{end} at parent {parent} for {element_count} elements"
                    );
                    visit(parent, Some(start..end));
                }
                pos += 1;
                boundary += 1;
            }
            boundary += usize::from(sizes.is_none());
        }
        Ok(())
    }
}
