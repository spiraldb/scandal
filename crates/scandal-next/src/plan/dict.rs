//! A dictionary has a second row domain. Compile its complete column into
//! one ordinary cell. Only the recipe is shared between scans.
use std::sync::Arc;

use vortex_array::arrays::scalar_fn::ScalarFnArrayExt;
use vortex_array::arrays::{
    ChunkedArray, ConstantArray, DictArray, ListArray, ListViewArray, PrimitiveArray, ScalarFn,
    StructArray,
};
use vortex_array::arrays::{RunEnd, runend::RunEndArraySlotsExt};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::cast::Cast;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray, match_each_integer_ptype};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure};
use vortex_mask::Mask;

use super::{
    Bound, Cell, Children, ColumnPlan, DType, Evidence, Piece, Requests, Shape, Span, Step,
    VortexSession,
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
        let refine = Cell::read(entries.clone(), |d| {
            Ok(Step::Ready(Self::resident(d.array.as_ref().clone()), 0))
        });
        let plan = Self::unopened(u64::MAX, dtype, refine);
        plan.whole.get_or_init(|| entries);
        Arc::new(plan)
    }

    pub fn resident(array: ArrayRef) -> Arc<Self> {
        Arc::new(Self::array(
            array.len() as u64,
            array.dtype().clone(),
            Cell::ready(array),
            |a| Ok(a.as_ref().clone()),
        ))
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
        .with_evidence(Evidence::zones(table))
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
        let (rows, dtype) = (self.rows(), self.dtype().clone());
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
                        mask: Mask::new_true(usize::try_from(rows)?),
                    };
                    let mut ctx = Self::context(session);
                    let array = leaf.codec.decode_erased(&[piece], &mut ctx)?;
                    vortex_ensure!(array.len() as u64 == rows, "wrong dictionary length");
                    Dictionary::finish(array)
                })
            }
            Shape::Concat { row_ends, .. } => {
                let cells = (0..row_ends.len())
                    .map(|i| self.get(i)?.materialize())
                    .collect::<VortexResult<Vec<_>>>()?;
                Cell::bind(cells, move |parts, _| {
                    let arrays = parts.map(|d| d.array.as_ref().clone()).collect::<Vec<_>>();
                    let array = ChunkedArray::try_new(arrays, dtype.clone())?.into_array();
                    Dictionary::finish(array)
                })
            }
            Shape::Dict { codes, values } => Cell::bind(
                (codes.materialize()?, values.materialize()?),
                |(codes, values), session| {
                    let mut ctx = Self::context(session);
                    let a =
                        values.select(values.checked(codes.array.as_ref().clone(), &mut ctx)?)?;
                    Dictionary::finish(a)
                },
            ),
            Shape::Unopened(cell) | Shape::Packed(cell) => Cell::read(
                (cell.clone(), None::<Cell<Dictionary>>),
                move |(plan, entries)| {
                    vortex_ensure!(
                        plan.rows() == rows && plan.dtype() == &dtype,
                        "invalid dictionary refinement"
                    );
                    let Some(entries) = entries else {
                        return Ok(Step::More(plan.materialize()?));
                    };
                    Ok(Step::Ready(
                        Dictionary::new(entries.array.clone()),
                        entries.array.nbytes() as usize,
                    ))
                },
            ),
            Shape::Struct { .. } => {
                let names = dtype.as_struct_fields().names().clone();
                let fields = (0..names.len())
                    .map(|i| self.field(i)?.array_value())
                    .collect::<VortexResult<Vec<_>>>()?;
                Cell::read(fields, move |fields| {
                    let fields = fields.map(|a| a.as_ref().clone()).collect::<Vec<_>>();
                    Dictionary::finish(
                        StructArray::try_new(
                            names.clone(),
                            fields,
                            rows as usize,
                            Validity::NonNullable,
                        )?
                        .into_array(),
                    )
                })
            }
            Shape::Deletes { .. } => vortex_bail!("deletes below a field"),
            Shape::List {
                offsets,
                elements,
                sizes,
            } => Cell::bind(
                (
                    sizes.as_ref().map(|s| s.array_value()).transpose()?,
                    (offsets.array_value()?, elements.array_value()?),
                ),
                |(sizes, (offsets, elements)), session| {
                    let mut ctx = Self::context(session);
                    let offsets = offsets.as_ref().clone();
                    let elements = elements.as_ref().clone();
                    let array = match sizes {
                        Some(sizes) => ListViewArray::try_new(
                            elements,
                            offsets,
                            sizes.as_ref().clone(),
                            Validity::NonNullable,
                            &mut ctx,
                        )?
                        .into_array(),
                        None => {
                            ListArray::try_new(elements, offsets, Validity::NonNullable, &mut ctx)?
                                .into_array()
                        }
                    };
                    Dictionary::finish(array)
                },
            ),
            Shape::Validity { child, valid } => Cell::bind(
                (child.materialize()?, valid.materialize()?),
                |(values, flags), session| {
                    let array = Self::mask(
                        values.array.as_ref().clone(),
                        flags.array.as_ref().clone(),
                        &mut Self::context(session),
                    )?;
                    Dictionary::finish(array)
                },
            ),
        };
        Ok(self.whole.get_or_init(|| cell).clone())
    }
}

impl<const R: bool> super::Plan<R> {
    pub fn holding_column(self, column: &ColumnPlan) -> VortexResult<Self> {
        Ok(self.holding(&column.materialize()?))
    }
}

impl Dictionary {
    fn finish<R>(array: ArrayRef) -> VortexResult<Step<Self, R>> {
        let weight = array.nbytes() as usize;
        Ok(Step::Ready(Self::new(Arc::new(array)), weight))
    }

    pub fn checked(&self, codes: ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        checked_codes(codes, self.array.len(), ctx)
    }

    pub fn select(&self, codes: ArrayRef) -> VortexResult<ArrayRef> {
        if self.array.is_empty() {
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

    use vortex_array::arrays::PrimitiveArray;
    use vortex_array::dtype::{Nullability, StructFields};
    use vortex_expr::{col, eq, lit};

    use super::*;
    use crate::condition::{BITMAP_EVALS, Conditions};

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
fn checked_codes(codes: ArrayRef, len: usize, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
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
