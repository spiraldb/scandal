//! A dictionary has a second row domain. Compile its complete column into
//! one ordinary cell. Only the recipe is shared between scans.
use std::sync::Arc;

use crate::decode::{Arrived, scope::Scope};
use crate::kernel::RowSet;
use scandal_vortex_kernels::histogram::{self, HistogramSlot};
use vortex_array::arrays::scalar_fn::ScalarFnArrayExt;
use vortex_array::arrays::{ConstantArray, DictArray, PrimitiveArray, ScalarFn};
use vortex_array::arrays::{RunEnd, runend::RunEndArraySlotsExt};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{FieldMask, PType};
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::cast::Cast;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray, match_each_integer_ptype};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure};

use super::{
    Bound, Cell, Children, ColumnPlan, DType, Piece, Requests, Shape, Span, Step, VortexSession,
};
use crate::condition::{Dictionary, Zone, ZoneTable};

impl ColumnPlan {
    /// Each valid integer code selects one entry. Null codes and null
    /// entries both yield null. Zero entries therefore permit only null codes.
    /// A dictionary can supply another's entries. Structs require a field
    /// walk and cannot be addressed by a scalar code.
    #[track_caller]
    pub fn dict(codes: Arc<Self>, values: Arc<Self>) -> VortexResult<Self> {
        vortex_ensure!(codes.dtype().is_int(), "dictionary codes must be integers");
        vortex_ensure!(!values.dtype().is_struct(), "dictionary of structs");
        // Compose the gathers before opening either domain. Only inner
        // codes selected by the outer codes are indices into the final table.
        if let Shape::Dict {
            codes: inner,
            values: table,
        } = values.shape()
        {
            return Self::dict(Arc::new(Self::dict(codes, inner.clone())?), table.clone());
        }
        let dtype = values
            .dtype()
            .union_nullability(codes.dtype().nullability());
        let cell = values.materialize()?;
        Ok(Self::new(codes.rows(), dtype, Shape::Dict { codes, values }).holding(&cell))
    }

    /// Decode a dictionary of unknown cardinality from declared inputs.
    /// Charge only the bytes added by the decoder. The refined column
    /// and the codes' consumer depend on the same checked value.
    pub fn read_entries<R: Requests>(
        dtype: DType,
        input: R,
        decode: impl Fn(Bound<'_, R>) -> VortexResult<Step<ArrayRef, R::More>> + Send + Sync + 'static,
    ) -> Arc<Self> {
        let expected = dtype.clone();
        let entries = Cell::read(input, move |input| {
            let (array, weight) = match decode(input)? {
                Step::More(needs) => return Ok(Step::More(needs)),
                Step::Ready(array, weight) => (array, weight),
            };
            vortex_ensure!(
                array.dtype() == &expected,
                "expected {expected}, got {}",
                array.dtype()
            );
            Ok(Step::Ready(Dictionary::new(Arc::new(array)), weight))
        });
        Self::from_entries(dtype, entries)
    }

    pub(super) fn from_entries(dtype: DType, entries: Cell<Dictionary>) -> Arc<Self> {
        let refine = Cell::read(entries.clone(), |d| {
            Ok(Step::Ready(Self::resident(d.array.as_ref().clone()), 0))
        });
        let plan = Self::unopened(u64::MAX, dtype, refine);
        plan.whole.get_or_init(|| entries);
        Arc::new(plan)
    }

    pub fn resident(array: ArrayRef) -> Arc<Self> {
        Arc::new(Self::from_array(array))
    }

    fn from_array(array: ArrayRef) -> Self {
        Self::array(
            array.len() as u64,
            array.dtype().clone(),
            Cell::ready(array),
            |a| Ok(a.as_ref().clone()),
        )
    }

    /// One value in every row, with the zone that says so.
    pub fn constant(rows: u64, value: Scalar) -> Self {
        if let DType::Struct(fields, _) = value.dtype() {
            // A struct projects by field. Its validity masks every child,
            // including required children of a null struct.
            let structure = value.as_struct();
            let mut values = structure.fields_iter();
            let children = fields.fields().map(|ty| {
                let field = values
                    .as_mut()
                    .and_then(Iterator::next)
                    .unwrap_or_else(|| Scalar::default_value(&ty));
                Arc::new(Self::constant(rows, field))
            });
            let valid = value
                .dtype()
                .is_nullable()
                .then(|| Arc::new(Self::constant(rows, (!value.is_null()).into())));
            return Self::structure(
                rows,
                value.dtype().clone(),
                Children::resident(children.collect()),
                valid,
            )
            .expect("constant validity follows the struct type");
        }
        let table = Cell::bind(Cell::ready(value.clone()), move |value, session| {
            let zone = Zone::from_constant(&value, rows);
            Ok(Step::Ready(
                ZoneTable::from_zones(
                    value.dtype().clone(),
                    [rows].into(),
                    &[zone],
                    &mut Self::context(session),
                )?,
                0,
            ))
        });
        Self::array(rows, value.dtype().clone(), Vec::<Span>::new(), move |_| {
            Ok(ConstantArray::new(value.clone(), rows as usize).into_array())
        })
        .with_zones(table)
    }

    /// Shared recipe for the independent domain named by a Dict.
    pub(crate) fn entries(&self) -> &Cell<Dictionary> {
        self.whole.get().expect("compiled by dict")
    }

    pub(super) fn context(session: Option<&VortexSession>) -> ExecutionCtx {
        ExecutionCtx::new(
            session
                .cloned()
                .unwrap_or_else(crate::session::new_scan_session),
        )
    }

    /// Decode this column (for example one refined page) as a shared cell.
    pub fn array_value(&self) -> VortexResult<Cell<ArrayRef>> {
        Ok(Cell::read(self.materialize()?, |value| {
            Ok(Step::Ready(value.array.as_ref().clone(), 0))
        }))
    }

    pub(crate) fn materialize(&self) -> VortexResult<Cell<Dictionary>> {
        if let Some(cell) = self.whole.get() {
            return Ok(cell.clone());
        }
        let rows = self.rows();
        let cell = match self.shape() {
            Shape::Leaf(leaf) => {
                let leaf = leaf.clone();
                Cell::recipe(leaf.inputs.to_vec(), move |inputs, session| {
                    let opened = match leaf.open(inputs)? {
                        Step::More(needs) => return Ok(Step::More(needs)),
                        Step::Ready(opened, _) => opened,
                    };
                    let piece = Piece {
                        opened,
                        rows: 0..rows,
                        mask: RowSet::from_range(0..rows),
                    };
                    let mut ctx = Self::context(session);
                    let array = leaf.codec.decode_erased(&[piece], &mut ctx)?;
                    vortex_ensure!(array.len() as u64 == rows, "wrong dictionary length");
                    Dictionary::finish(array)
                })
            }
            _ => Cell::bind(self.loaded()?, move |plan, session| {
                let mut ctx = Self::context(session);
                let scope = Scope::<()>::default();
                let whole = vec![FieldMask::All].into();
                let array = Arrived::new(&|_| None, &ctx.clone(), &scope)
                    .chunk(&plan, 0, &RowSet::from_range(0..rows), &whole, &mut ctx)?
                    .expect("all leaves are resident");
                Dictionary::finish(array)
            }),
        };
        Ok(self.whole.get_or_init(|| cell).clone())
    }

    fn loaded_node<R: Requests>(
        &self,
        inputs: R,
        shape: impl Fn(Bound<'_, R>) -> Shape<false> + Send + Sync + 'static,
    ) -> Cell<Self> {
        let (rows, dtype) = (self.rows(), self.dtype().clone());
        Cell::read(inputs, move |args| {
            Ok(Step::Ready(Self::new(rows, dtype.clone(), shape(args)), 0))
        })
    }

    /// Resolve the leaves without interpreting any offsets or indices.
    /// The ordinary decoder selects their visible rows in the enclosing
    /// column's coordinates, even when a layout arrives in a later wave.
    fn loaded(&self) -> VortexResult<Cell<Self>> {
        Ok(match self.shape() {
            Shape::Leaf(_) => Cell::read(self.array_value()?, |a| {
                Ok(Step::Ready(Self::from_array(a.as_ref().clone()), 0))
            }),
            Shape::Concat { row_ends, .. } => {
                let parts = (0..row_ends.len())
                    .map(|i| self.get(i)?.loaded())
                    .collect::<VortexResult<Vec<_>>>()?;
                let ends = row_ends.clone();
                self.loaded_node(parts, move |parts| Shape::Concat {
                    row_ends: ends.clone(),
                    children: Children::resident(parts.collect()),
                })
            }
            Shape::Struct { .. } => {
                let fields = (0..self.dtype().as_struct_fields().names().len())
                    .map(|i| self.field(i)?.loaded())
                    .collect::<VortexResult<Vec<_>>>()?;
                self.loaded_node(fields, |fields| Shape::Struct {
                    fields: Children::resident(fields.collect()),
                })
            }
            Shape::Unopened(cell) | Shape::Packed(cell) => {
                let (rows, dtype) = (self.rows(), self.dtype().clone());
                Cell::read((cell.clone(), None::<Cell<Self>>), move |(plan, loaded)| {
                    vortex_ensure!(
                        plan.rows() == rows && plan.dtype() == &dtype,
                        "invalid dictionary refinement"
                    );
                    match loaded {
                        Some(p) => Ok(Step::Ready(
                            Self::packed(rows, dtype.clone(), Cell::ready(p)),
                            0,
                        )),
                        None => Ok(Step::More(plan.loaded()?)),
                    }
                })
            }
            Shape::Dict { codes, values } => Cell::read(
                (codes.loaded()?, values.array_value()?),
                |(codes, values)| {
                    let values = Self::resident(values.as_ref().clone());
                    Ok(Step::Ready(Self::dict(codes, values)?, 0))
                },
            ),
            Shape::List {
                offsets,
                elements,
                sizes,
            } => {
                let sizes = sizes.as_ref().map(|s| s.loaded()).transpose()?;
                self.loaded_node(
                    (sizes, (offsets.loaded()?, elements.loaded()?)),
                    |(sizes, (offsets, elements))| Shape::List {
                        sizes,
                        offsets,
                        elements,
                    },
                )
            }
            Shape::Validity { child, valid } => self
                .loaded_node((child.loaded()?, valid.loaded()?), |(child, valid)| {
                    Shape::Validity { child, valid }
                }),
            Shape::Deletes { .. } => vortex_bail!("deletes below a field"),
        })
    }
}

impl<const R: bool> super::Plan<R> {
    pub fn holding_column(self, column: &ColumnPlan) -> VortexResult<Self> {
        Ok(self.holding(&column.materialize()?))
    }
}

impl Dictionary {
    pub(super) fn finish<R>(array: ArrayRef) -> VortexResult<Step<Self, R>> {
        let weight = array.nbytes() as usize;
        Ok(Step::Ready(Self::new(Arc::new(array)), weight))
    }

    /// Check the indices and join them to the entries.
    pub fn bind(&self, codes: ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        self.bind_checked(checked_codes(codes, self.array.len(), ctx)?)
    }

    /// A successful histogram validates every non-null index. Only the
    /// exact array we bind here can use those counts during reduction.
    pub(crate) fn bind_for_page(
        &self,
        codes: ArrayRef,
        slot: Option<&HistogramSlot>,
        unary_filter: bool,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        if let Some(slot) = slot
            && let Some(counts) = histogram::count(&codes, self.array.len(), ctx)?
        {
            let array = self.bind_checked(codes)?;
            slot.set(Some((array.clone(), counts)));
            return Ok(array);
        }
        // Let an encoded page produce narrow indices directly. The cast
        // checks representability, then bind checks the dictionary bound.
        if unary_filter
            && let DType::Primitive(PType::U32, nullability) = *codes.dtype()
            && !codes.is_canonical()
            && !codes.is::<RunEnd>()
            && !codes.is_empty()
        {
            let width = match self.array.len() {
                1..=256 => PType::U8,
                257..=65536 => PType::U16,
                _ => return self.bind(codes, ctx),
            };
            // A declined kernel should only decode the original codes.
            let cast = codes.cast(DType::Primitive(width, nullability))?;
            if let Some(narrow) = ctx.try_execute_parent(&cast)? {
                return self.bind(narrow, ctx);
            }
        }
        self.bind(codes, ctx)
    }

    fn bind_checked(&self, codes: ArrayRef) -> VortexResult<ArrayRef> {
        if self.array.is_empty() {
            // With no nullable codes the checked selection must itself be empty.
            if !codes.dtype().is_nullable() {
                return Ok(self.array.as_ref().clone());
            }
            return Ok(ConstantArray::new(
                Scalar::null(self.array.dtype().as_nullable()),
                codes.len(),
            )
            .into_array());
        }
        if let Some(expr) = self.array.as_opt::<ScalarFn>()
            && expr.scalar_fn().is::<Cast>()
        {
            let dtype = self
                .array
                .dtype()
                .union_nullability(codes.dtype().nullability());
            return expr.child_at(0).take(codes)?.cast(dtype);
        }
        Ok(
            DictArray::try_new(codes, self.strings.get().unwrap_or(&self.array).clone())?
                .into_array(),
        )
    }
}

#[cfg(test)]
mod tests {

    use vortex_array::arrays::{ChunkedArray, PrimitiveArray};
    use vortex_array::dtype::{Nullability, StructFields};
    use vortex_expr::{col, eq, lit};

    use super::*;
    use crate::condition::{BITMAP_EVALS, Conditions};

    #[test]
    fn empty_dictionary_preserves_the_combined_nullability() -> VortexResult<()> {
        let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
        let empty = PrimitiveArray::from_iter(0..0i32).into_array();
        for values in [
            empty.clone(),
            empty.clone().cast(empty.dtype().as_nullable())?,
        ] {
            let dictionary = Dictionary::new(Arc::new(values.clone()));
            for codes in [
                PrimitiveArray::from_iter(0..0u32).into_array(),
                PrimitiveArray::from_option_iter(std::iter::empty::<Option<u32>>()).into_array(),
                PrimitiveArray::from_option_iter([None::<u32>]).into_array(),
            ] {
                let bound = dictionary.bind(codes.clone(), &mut ctx)?;
                assert_eq!(
                    bound.dtype(),
                    &values
                        .dtype()
                        .union_nullability(codes.dtype().nullability())
                );
                assert_eq!(bound.len(), codes.len());
                if !codes.is_empty() {
                    assert!(bound.execute_scalar(0, &mut ctx)?.is_null());
                }
            }
            assert!(
                dictionary
                    .bind(PrimitiveArray::from_iter([0u32]).into_array(), &mut ctx)
                    .is_err()
            );
        }
        Ok(())
    }

    #[test]
    fn unary_codes_preserve_nulls_and_reject_overflow() -> VortexResult<()> {
        let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
        let codes = |index: u32| -> VortexResult<ArrayRef> {
            let part = PrimitiveArray::from_option_iter([Some(index), None]).into_array();
            Ok(
                ChunkedArray::try_new([part.clone(), part.clone()], part.dtype().clone())?
                    .into_array(),
            )
        };
        for len in [256u32, 257, 65536, 65537] {
            let entries = PrimitiveArray::from_iter(0..len).into_array();
            let dictionary = Dictionary::new(Arc::new(entries));
            let bound = dictionary.bind_for_page(codes(len - 1)?, None, true, &mut ctx)?;
            assert_eq!(
                bound.execute_scalar(0, &mut ctx)?,
                Scalar::from(Some(len - 1))
            );
            assert!(bound.execute_scalar(1, &mut ctx)?.is_null());
            assert!(
                dictionary
                    .bind_for_page(codes(len)?, None, true, &mut ctx)
                    .is_err()
            );
        }
        Ok(())
    }

    #[test]
    fn declining_histogram_cannot_hide_an_invalid_code() {
        let session = crate::session::new_scan_session();
        let dictionary = Dictionary::new(Arc::new(PrimitiveArray::from_iter([7i64]).into_array()));
        let codes = PrimitiveArray::from_iter([0u32, 1]).into_array();
        let slot = HistogramSlot::default();
        scandal_vortex_kernels::histogram::register_code_histogram(
            &session,
            codes.encoding_id(),
            |_, counts, _| {
                counts[0] = 2;
                Ok(false)
            },
        );
        let mut ctx = ExecutionCtx::new(session);
        let error = dictionary
            .bind_for_page(codes, Some(&slot), false, &mut ctx)
            .unwrap_err();
        assert!(error.to_string().contains("dictionary code outside"));
        assert!(slot.take().is_none());
    }

    #[test]
    fn whole_list_views_keep_overlapping_values_and_parent_validity() -> VortexResult<()> {
        let session = crate::session::new_scan_session();
        let mut ctx = ExecutionCtx::new(session.clone());
        let column = |values: &[u64]| {
            ColumnPlan::resident(PrimitiveArray::from_iter(values.iter().copied()).into_array())
        };
        let items = column(&[10, 20, 30]);
        let lists = ColumnPlan::list(
            DType::list(items.dtype().clone(), Nullability::NonNullable),
            column(&[1, 0, 0, 3]),
            items,
            Some(column(&[2, 2, 3, 0])),
        )?;
        let flags = vortex_array::arrays::BoolArray::from_iter([true, true, false, true]);
        let plan = ColumnPlan::nullable(Arc::new(lists), ColumnPlan::resident(flags.into_array()))?;
        let values = crate::seam::load(&plan.array_value()?, &session, |_| unreachable!())?;
        for (i, expected) in [
            Some(vec![20u64, 30]),
            Some(vec![10, 20]),
            None,
            Some(vec![]),
        ]
        .into_iter()
        .enumerate()
        {
            let value = values.execute_scalar(i, &mut ctx)?;
            assert_eq!(
                value.as_list().elements(),
                expected.map(|v| v.into_iter().map(Scalar::from).collect())
            );
        }
        Ok(())
    }

    #[test]
    fn integer_miss_needs_no_entry_bitmap() -> VortexResult<()> {
        let session = crate::session::new_scan_session();
        let mut ctx = ExecutionCtx::new(session.clone());
        let values = PrimitiveArray::from_iter((0..65535i64).map(|i| 2 * i)).into_array();
        let root = DType::Struct(
            StructFields::from_iter([("x", values.dtype().clone())]),
            Nullability::NonNullable,
        );
        for (x, hit) in [(65535, false), (131068, true)] {
            let filter = eq(col("x"), lit(x as i64)).bind(&root)?;
            let filters = Conditions::compile(&root, Some(&filter), &[])?;
            let condition = filters.iter().next().unwrap();
            BITMAP_EVALS.set(0);
            crate::condition::ZONE_TRIALS.set(0);
            let proof = condition.prove_values(0..2, &values, true, &mut ctx)?;
            assert_eq!(crate::condition::ZONE_TRIALS.take(), 1);
            assert_eq!(proof.permits(0, true), hit);
            assert_eq!(BITMAP_EVALS.take(), usize::from(hit));
        }
        Ok(())
    }
}

#[cfg(test)]
thread_local! {
    static WIDENED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[expect(
    clippy::unnecessary_cast,
    reason = "The same expression is expanded for every integer width, including u64."
)]
pub(crate) fn checked_codes(
    codes: ArrayRef,
    len: usize,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    vortex_ensure!(
        codes.dtype().is_int(),
        "expected integer dictionary indices"
    );
    // Checking one index per run proves every repetition. A slice may
    // retain unused entries, so only a successful check is conclusive.
    if let Some(runs) = codes.as_opt::<RunEnd>()
        && runs.values().len() < codes.len()
        && checked_codes(runs.values().clone(), len, ctx).is_ok()
    {
        return Ok(codes);
    }
    let codes = codes.execute::<PrimitiveArray>(ctx)?;
    let in_range = match_each_integer_ptype!(codes.ptype(), |I| {
        let slice = codes.as_slice::<I>();
        // Reduce in the native code width. Only inspect validity if
        // an outlier could be the unused payload of a null code.
        I::MIN == 0 && (I::MAX as u64) < len as u64
            || (I::MIN == 0
                || slice
                    .iter()
                    .copied()
                    .min()
                    .is_none_or(|i| i128::from(i) >= 0))
                && slice.iter().copied().max().is_none_or(|i| {
                    #[cfg(test)]
                    WIDENED.set(WIDENED.get() + 1);
                    (i as u64) < len as u64
                })
            || slice
                .iter()
                .zip(codes.validity()?.execute_mask(codes.len(), ctx)?.iter())
                .all(|(&i, ok)| !ok || (i as u64) < len as u64)
    });
    vortex_ensure!(in_range, "dictionary code outside {len} entries");
    Ok(codes.into_array())
}

#[cfg(test)]
#[test]
fn unsigned_code_bounds_only_widen_the_maximum() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
    let codes = PrimitiveArray::from_iter((0..30000u16).rev()).into_array();
    WIDENED.set(0);
    let checked = checked_codes(codes.clone(), 30000, &mut ctx)?;
    assert_eq!(checked.addr(), codes.addr());
    assert!(checked_codes(codes, 29999, &mut ctx).is_err());
    assert!(
        checked_codes(
            PrimitiveArray::from_iter([1i16, -1, 0]).into_array(),
            3,
            &mut ctx
        )
        .is_err()
    );
    assert!(WIDENED.take() <= 5);
    Ok(())
}
