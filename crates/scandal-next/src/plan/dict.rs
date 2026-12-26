//! A dictionary has a second row domain. Compile its complete column into
//! one ordinary cell. Only the recipe is shared between scans.
use std::sync::{Arc, OnceLock};

use parking_lot::Mutex;
use vortex_array::arrays::scalar_fn::ScalarFnArrayExt;
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::scalar_fn::builtin::cast::Cast;
use vortex_array::arrays::{ScalarFn, ChunkedArray, ConstantArray, DictArray};
use vortex_array::scalar::Scalar;
use vortex_array::arrays::{VarBinView, VarBinViewArray};
use vortex_array::stats::{Stat, StatsProviderExt};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure};
use vortex_mask::Mask;

use super::{Cell, ColumnPlan, DType, Need, Piece, Shape, Span, AnyCell, Step, VortexSession};
use crate::condition::{Condition, ConditionId, Generation, Verdict};

pub(crate) struct Dictionary {
    array: Arc<ArrayRef>,
    // Same key and lifetime as the entries. Tests serialize the first expansion.
    strings: OnceLock<ArrayRef>,
    tests: Mutex<Vec<(ConditionId, Generation, Verdict)>>,
}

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
        if let Shape::Dict { codes: inner, values: table } = values.shape() {
            return Self::dict(Arc::new(Self::dict(codes, inner.clone())?), table.clone())
        }
        let dtype = values.dtype().union_nullability(codes.dtype().nullability());
        let cell = values.materialize()?;
        Ok(Self::new(codes.rows(), dtype, Shape::Dict { codes, values }).holding(&cell))
    }

    /// An array whose cardinality is only known after reading its header.
    /// It has an independent row domain. Refinement supplies the exact count.
    pub fn deferred_array(dtype: DType, array: Cell<ArrayRef>) -> Arc<Self> {
        let input = array.clone();
        let refine = Cell::read(input, |a| Ok(Step::Ready(Self::resident(a.as_ref().clone()), 0)));
        let plan = Self::unopened(u64::MAX, dtype.clone(), refine);
        plan.whole.get_or_init(|| Cell::read(array, move |a| {
            vortex_ensure!(a.dtype() == &dtype, "expected {dtype}, got {}", a.dtype());
            Ok(Step::Ready(Dictionary::new(a), 0))
        }));
        Arc::new(plan)
    }

    pub fn resident(array: ArrayRef) -> Arc<Self> {
        Arc::new(Self::array(array.len() as u64, array.dtype().clone(), Cell::ready(array), |a| Ok(a.as_ref().clone())))
    }

    /// Shared recipe for the independent domain named by a Dict.
    pub(crate) fn entries(&self) -> &Cell<Dictionary> {
        self.whole.get().expect("compiled by dict")
    }

    /// Asking for the dictionary first can split one contiguous read.
    pub(crate) fn adjacent(&self, values: &Self) -> bool {
        fn extent(mut needs: &[Need]) -> Option<Span> {
            while let [Need::Value(cell)] = needs { needs = cell.inputs() }
            match needs { [Need::Bytes(s)] => Some(*s), _ => None }
        }
        let keys = match self.shape() {
            Shape::Leaf(leaf) => leaf.inputs(),
            Shape::Packed(cell) => cell.0.inputs(),
            _ => return false,
        };
        let Some(k) = extent(keys) else { return false };
        let Some(v) = extent(values.entries().0.inputs()) else { return false };
        k.object == v.object && (v.offset.checked_add(v.len.into()) == Some(k.offset)
            || k.offset.checked_add(k.len.into()) == Some(v.offset))
    }

    fn context(session: Option<&VortexSession>) -> ExecutionCtx {
        ExecutionCtx::new(session.cloned().unwrap_or_else(scandal::session::new_scan_session))
    }

    fn materialize(&self) -> VortexResult<Cell<Dictionary>> {
        if let Some(cell) = self.whole.get() { return Ok(cell.clone()) }
        let (rows, dtype) = (self.rows(), self.dtype().clone());
        let cell = match self.shape() {
            Shape::Leaf(leaf) => {
                let leaf = leaf.clone();
                Cell::recipe(leaf.inputs.to_vec(), leaf.likely.to_vec(), false, move |inputs, session| {
                    let opened = match leaf.open(inputs)? {
                        Step::More(needs) => return Ok(Step::More(needs)),
                        Step::Ready(opened, _) => opened,
                    };
                    let piece = Piece { opened, rows: 0..rows, mask: Mask::new_true(usize::try_from(rows)?) };
                    let mut ctx = Self::context(session);
                    let array = leaf.codec.decode_erased(&[piece], &mut ctx)?;
                    vortex_ensure!(array.len() as u64 == rows, "wrong dictionary length");
                    Dictionary::finish(array)
                })
            }
            Shape::Concat { row_ends, .. } => {
                let cells = (0..row_ends.len()).map(|i| self.get(i)?.materialize()).collect::<VortexResult<Vec<_>>>()?;
                Cell::bind(cells, Vec::<Span>::new(), move |parts, _| {
                    let arrays = parts.map(|d| d.array.as_ref().clone()).collect::<Vec<_>>();
                    let array = ChunkedArray::try_new(arrays, dtype.clone())?.into_array();
                    Dictionary::finish(array)
                })
            }
            Shape::Dict { codes, values } => {
                Cell::bind((codes.materialize()?, values.materialize()?), Vec::<Span>::new(), |(codes, values), session| {
                    let mut ctx = Self::context(session);
                    let a = values.select(values.checked(codes.array.as_ref().clone(), &mut ctx)?)?;
                    Dictionary::finish(a)
                })
            }
            Shape::Unopened(cell) | Shape::Packed(cell) => {
                Cell::read((cell.clone(), None::<Cell<Dictionary>>), move |(plan, entries)| {
                    vortex_ensure!(plan.rows() == rows && plan.dtype() == &dtype, "invalid dictionary refinement");
                    let Some(entries) = entries else { return Ok(Step::More(plan.materialize()?)) };
                    Ok(Step::Ready(Dictionary::new(entries.array.clone()), entries.array.nbytes() as usize))
                })
            }
            Shape::Struct { .. } => vortex_bail!("dictionary of structs"),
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
    fn new(array: Arc<ArrayRef>) -> Self { Self { array, strings: OnceLock::new(), tests: Mutex::default() } }

    fn finish<R>(array: ArrayRef) -> VortexResult<Step<Self, R>> {
        // Keep the encoding supplied by the codec, including compressed Vortex values.
        let mut weight = array.nbytes() as usize;
        if matches!(array.dtype(), DType::Utf8(_)) && !array.is::<VarBinView>() {
            // Reserve for shared views from the encoded size hint, without
            // requesting a statistic or decoding an equality-only dictionary.
            let bytes = array.statistics().get_as::<u64>(Stat::UncompressedSizeInBytes)
                .into_inner().unwrap_or(array.nbytes()) as usize;
            weight = weight.saturating_add(bytes).saturating_add(array.len().saturating_mul(16));
        }
        Ok(Step::Ready(Self::new(Arc::new(array)), weight))
    }

    pub fn test(&self, condition: &Condition, selected: Option<usize>, ctx: &mut ExecutionCtx) -> VortexResult<Option<Verdict>> {
        // A deferred expression may fail on entries no code reaches.
        if self.array.is::<ScalarFn>() { return Ok(None) }
        let id = condition.id();
        let generation = condition.generation();
        let mut tests = self.tests.lock();
        if let Some((_, _, verdict)) = tests.iter().find(|(i, g, _)| (*i, *g) == (id, generation)) {
            return Ok(Some(verdict.clone()));
        }
        // Reuse a previous proof even for a small selection. On a miss,
        // there is no gain from testing more entries than surviving rows.
        if selected.is_some_and(|rows| rows < self.array.len()) { return Ok(None) }
        // Compressed strings support equality and empty-string tests directly.
        // A nonempty ordered bound needs the plain values. Reuse them across
        // tighter bounds, selections and output instead of expanding each time.
        if matches!(self.array.dtype(), DType::Utf8(_)) && !self.array.is::<VarBinView>()
            && self.strings.get().is_none() && condition.orders_strings()
        {
            let plain = self.array.as_ref().clone().execute::<VarBinViewArray>(ctx)?.into_array();
            self.strings.get_or_init(|| plain);
        }
        let entries = self.strings.get().unwrap_or(&self.array);
        let Some(verdict) = condition.test_values(entries, ctx)? else { return Ok(None) };
        tests.retain(|(i, _, _)| *i != id);
        tests.push((id, generation, verdict.clone()));
        Ok(Some(verdict))
    }

    pub fn checked(&self, codes: ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        crate::recipes::checked_codes(codes, self.array.len(), ctx)
    }

    pub fn select(&self, codes: ArrayRef) -> VortexResult<ArrayRef> {
        if self.array.is_empty() {
            return Ok(ConstantArray::new(Scalar::null(self.array.dtype().as_nullable()), codes.len()).into_array());
        }
        if let Some(expr) = self.array.as_opt::<ScalarFn>() && expr.scalar_fn().is::<Cast>() {
            let dtype = self.array.dtype().union_nullability(codes.dtype().nullability());
            return expr.child_at(0).take(codes)?.cast(dtype)
        }
        Ok(DictArray::try_new(codes, self.strings.get().unwrap_or(&self.array).clone())?.into_array())
    }
}

#[cfg(test)]
mod tests {
    use vortex_array::arrays::dict::DictArraySlotsExt;
    use vortex_array::arrays::{Dict, PrimitiveArray, VarBinArray, VarBinView};
    use vortex_array::dtype::{Nullability, StructFields};
    use vortex_expr::{col, eq, lit, lt, not_eq};

    use crate::condition::{Advice, BITMAP_EVALS, Conditions};
    use super::*;

    #[test]
    fn ordered_string_tests_share_decoded_entries_with_gathers() -> VortexResult<()> {
        let session = scandal::session::new_scan_session();
        let mut ctx = ExecutionCtx::new(session.clone());
        let values = VarBinArray::from_strs(vec!["", "alpha", "omega"]).into_array();
        let root = DType::Struct(StructFields::new(["x"].into_iter().collect(), vec![values.dtype().clone()]), Nullability::NonNullable);
        let dict = Dictionary::new(Arc::new(values.clone()));
        let gather = || dict.select(PrimitiveArray::from_iter([2u8, 0, 1, 2]).into_array());
        let mut previous = None;
        let filter = not_eq(col("x"), lit("")).bind(&root)?;
        let advice = [Advice::new(lt(col("x"), lit("z")).bind(&root)?)?, Advice::new(lt(col("x"), lit("b")).bind(&root)?)?];
        let filters = Conditions::compile(&root, Some(&filter), &advice, &session)?;
        assert_eq!(filters.len(), 3);
        for (i, condition) in filters.iter().enumerate() {
            dict.test(condition, None, &mut ctx)?.unwrap();
            let out = gather()?;
            let entries = out.as_::<Dict>().values().clone();
            if i == 0 {
                assert_eq!(entries.addr(), values.addr());
            } else {
                assert!(entries.is::<VarBinView>());
                if let Some(addr) = previous { assert_eq!(addr, entries.addr()) }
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
        let root = DType::Struct(StructFields::from_iter([("x", values.dtype().clone())]), Nullability::NonNullable);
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
