//! A dictionary has a second row domain. Compile its complete column into
//! one ordinary cell. Only the recipe is shared between scans.
use std::sync::Arc;

use vortex_array::arrays::VarBinView;
use vortex_array::arrays::scalar_fn::ScalarFnArrayExt;
use vortex_array::arrays::{ChunkedArray, ConstantArray, DictArray, PrimitiveArray, ScalarFn};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::cast::Cast;
use vortex_array::stats::{Stat, StatsProviderExt};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray, match_each_integer_ptype};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure};
use vortex_mask::Mask;

use super::{
    Bound, Cell, ColumnPlan, DType, Evidence, Piece, Requests, Shape, Span, Step, VortexSession,
};
use crate::condition::{Dictionary, InclusiveUpper, Zone, ZoneTable};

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

    /// An array whose cardinality is only known after reading its header.
    /// It has an independent row domain. Refinement supplies the exact count.
    pub fn deferred_array(dtype: DType, array: Cell<ArrayRef>) -> Arc<Self> {
        Self::read_entries(dtype, array, |array| {
            Ok(Step::Ready(array.as_ref().clone(), 0))
        })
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
        let table = Cell::bind(
            Cell::ready(value.clone()),
            Vec::<Span>::new(),
            move |value, session| {
                let nan = value.dtype().is_float() && value.as_primitive().is_nan();
                let known = (!value.is_null()).then(|| Scalar::clone(&value));
                let count = |all: bool| Some(if all { rows } else { 0 });
                let zone = Zone {
                    upper: known.clone().map(InclusiveUpper),
                    min: known,
                    min_exact: true,
                    max_exact: true,
                    null_count: count(value.is_null()),
                    nan_count: count(nan),
                    ..Zone::default()
                };
                Ok(Step::Ready(
                    ZoneTable::from_zones(
                        value.dtype().clone(),
                        [rows].into(),
                        &[zone],
                        &mut Self::context(session),
                    )?,
                    0,
                ))
            },
        );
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
                .unwrap_or_else(scandal::session::new_scan_session),
        )
    }

    pub(crate) fn materialize(&self) -> VortexResult<Cell<Dictionary>> {
        if let Some(cell) = self.whole.get() {
            return Ok(cell.clone());
        }
        let (rows, dtype) = (self.rows(), self.dtype().clone());
        let cell = match self.shape() {
            Shape::Leaf(leaf) => {
                let leaf = leaf.clone();
                let mode = if leaf.codec().fixed_inputs() {
                    super::Mode::Fixed
                } else {
                    super::Mode::Extensible
                };
                Cell::recipe(
                    leaf.inputs.to_vec(),
                    leaf.likely.to_vec(),
                    mode,
                    move |inputs, session| {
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
                    },
                )
            }
            Shape::Concat { row_ends, .. } => {
                let cells = (0..row_ends.len())
                    .map(|i| self.get(i)?.materialize())
                    .collect::<VortexResult<Vec<_>>>()?;
                Cell::bind(cells, Vec::<Span>::new(), move |parts, _| {
                    let arrays = parts.map(|d| d.array.as_ref().clone()).collect::<Vec<_>>();
                    let array = ChunkedArray::try_new(arrays, dtype.clone())?.into_array();
                    Dictionary::finish(array)
                })
            }
            Shape::Dict { codes, values } => Cell::bind(
                (codes.materialize()?, values.materialize()?),
                Vec::<Span>::new(),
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
            Shape::Struct { .. } => vortex_bail!("dictionary of structs"),
            Shape::Deletes { .. } => vortex_bail!("deletes below a field"),
            Shape::List { .. } => {
                vortex_bail!("a whole column of lists stored as offsets and elements")
            }
            Shape::Validity { child, valid } => Cell::bind(
                (child.materialize()?, valid.materialize()?),
                Vec::<Span>::new(),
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

    // Only the unkeyed resolver caches a second array for ordered tests.
    // Keyed proofs own their entry results separately.
    pub(crate) fn string_view_reserve(&self) -> usize {
        let array = &self.array;
        if !matches!(array.dtype(), DType::Utf8(_)) || array.is::<VarBinView>() {
            return 0;
        }
        let bytes = array
            .statistics()
            .get_as::<u64>(Stat::UncompressedSizeInBytes)
            .into_inner()
            .unwrap_or_else(|| array.nbytes()) as usize;
        bytes.saturating_add(array.len().saturating_mul(16))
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
    use vortex_array::arrays::dict::DictArraySlotsExt;
    use vortex_array::arrays::{Dict, PrimitiveArray, VarBinArray, VarBinView};
    use vortex_array::dtype::{Nullability, StructFields};
    use vortex_expr::{col, eq, lit, lt, not_eq};

    use super::*;
    use crate::condition::{Advice, BITMAP_EVALS, Conditions};

    #[test]
    fn ordered_string_tests_share_decoded_entries_with_gathers() -> VortexResult<()> {
        let session = scandal::session::new_scan_session();
        let mut ctx = ExecutionCtx::new(session.clone());
        let values = VarBinArray::from_strs(vec!["", "alpha", "omega"]).into_array();
        let root = DType::Struct(
            StructFields::new(["x"].into_iter().collect(), vec![values.dtype().clone()]),
            Nullability::NonNullable,
        );
        let Step::Ready(dict, weight) = Dictionary::finish::<()>(values.clone())? else {
            unreachable!()
        };
        assert_eq!(weight, values.nbytes() as usize);
        assert!(dict.string_view_reserve() >= 16 * values.len());
        let gather = || dict.select(PrimitiveArray::from_iter([2u8, 0, 1, 2]).into_array());
        let mut previous = None;
        let filter = not_eq(col("x"), lit("")).bind(&root)?;
        let advice = [
            Advice::new(lt(col("x"), lit("z")).bind(&root)?)?,
            Advice::new(lt(col("x"), lit("b")).bind(&root)?)?,
        ];
        let filters = Conditions::compile(&root, Some(&filter), &advice, &session)?;
        assert_eq!(filters.len(), 3);
        for (i, condition) in filters.iter().enumerate() {
            dict.filter(
                condition,
                &PrimitiveArray::from_iter([2u8, 0, 1, 2]).into_array(),
                &mut ctx,
            )?
            .unwrap();
            let out = gather()?;
            let entries = out.as_::<Dict>().values().clone();
            if i == 0 {
                assert_eq!(entries.addr(), values.addr());
            } else {
                assert!(entries.is::<VarBinView>());
                if let Some(addr) = previous {
                    assert_eq!(addr, entries.addr())
                }
                previous = Some(entries.addr());
            }
        }
        Ok(())
    }

    #[test]
    fn integer_miss_needs_no_entry_bitmap() -> VortexResult<()> {
        let session = scandal::session::new_scan_session();
        let mut ctx = ExecutionCtx::new(session.clone());
        let values = PrimitiveArray::from_iter((0..65535i64).map(|i| 2 * i)).into_array();
        let root = DType::Struct(
            StructFields::from_iter([("x", values.dtype().clone())]),
            Nullability::NonNullable,
        );
        for (x, hit) in [(65535, false), (131068, true)] {
            let filter = eq(col("x"), lit(x as i64)).bind(&root)?;
            let filters = Conditions::compile(&root, Some(&filter), &[], &session)?;
            let condition = filters.iter().next().unwrap();
            BITMAP_EVALS.set(0);
            let proof = condition.prove_values(0..2, &values, &mut ctx)?;
            assert_eq!(proof.permits_value(0, true), hit);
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
    let mut ctx = ExecutionCtx::new(scandal::session::new_scan_session());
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
