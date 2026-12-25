//! A dictionary has a second row domain. Compile its complete column into
//! one ordinary cell. Only the recipe is shared between scans.
use std::sync::Arc;

use parking_lot::Mutex;
use vortex_array::arrays::{ChunkedArray, ConstantArray, DictArray, PrimitiveArray};
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray, match_each_unsigned_integer_ptype};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure};
use vortex_mask::Mask;

use super::{Cell, ColumnPlan, DType, Need, Piece, Shape, Span, AnyCell, Step, VortexSession};
use crate::condition::{Condition, ConditionId, Generation, Proof};
use scandal::kernel::RowSet;

pub(crate) struct Dictionary {
    array: Arc<ArrayRef>,
    tests: Mutex<Vec<(ConditionId, Generation, Verdict)>>,
}

impl ColumnPlan {
    /// Each valid unsigned code selects one entry. Null codes and null
    /// entries both yield null. Zero entries therefore permit only null codes.
    /// A dictionary can supply another's entries. Structs require a field
    /// walk and cannot be addressed by a scalar code.
    #[track_caller]
    pub fn dict(codes: Arc<Self>, values: Arc<Self>) -> VortexResult<Self> {
        vortex_ensure!(codes.dtype().is_unsigned_int(), "dictionary codes must be unsigned");
        vortex_ensure!(!values.dtype().is_struct(), "dictionary of structs");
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
            Shape::Leaf(leaf, _) => leaf.inputs(),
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
            Shape::Leaf(leaf, _) => {
                let leaf = leaf.clone();
                Cell::recipe(leaf.inputs.to_vec(), leaf.likely.to_vec(), move |inputs, session| {
                    let opened = match leaf.open(inputs)? {
                        Step::More(needs) => return Ok(Step::More(needs)),
                        Step::Ready(opened, _) => opened,
                    };
                    let piece = Piece { opened, rows: 0..rows, mask: Mask::new_true(usize::try_from(rows)?) };
                    let mut ctx = Self::context(session);
                    let array = leaf.codec.decode_erased(&[piece], &mut ctx)?;
                    vortex_ensure!(array.len() as u64 == rows, "wrong dictionary length");
                    Dictionary::finish(array, &mut ctx)
                })
            }
            Shape::Concat { row_ends, .. } => {
                let cells = (0..row_ends.len()).map(|i| self.get(i)?.materialize()).collect::<VortexResult<Vec<_>>>()?;
                Cell::bind(cells, Vec::<Span>::new(), move |parts, session| {
                    let arrays = parts.map(|d| d.array.as_ref().clone()).collect::<Vec<_>>();
                    let array = ChunkedArray::try_new(arrays, dtype.clone())?.into_array();
                    Dictionary::finish(array, &mut Self::context(session))
                })
            }
            Shape::Dict { codes, values } => {
                Cell::bind((codes.materialize()?, values.materialize()?), Vec::<Span>::new(), |(codes, values), session| {
                    let mut ctx = Self::context(session);
                    let a = values.select(values.checked(codes.array.as_ref().clone(), &mut ctx)?)?;
                    Dictionary::finish(a, &mut ctx)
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

#[derive(Clone)]
pub(crate) struct Verdict {
    hits: Mask,
    null: Option<bool>,
    // A null ancestor need not behave like a null field.
    ancestors: (bool, bool),
}

impl Verdict {
    pub fn proof(&self, not_null: bool, rows: u64) -> Proof {
        let null = self.null.filter(|_| !not_null);
        let none = self.hits.all_false() && null != Some(true) && self.ancestors.0;
        let all = self.hits.all_true() && null != Some(false) && self.ancestors.1;
        let range = |yes| if yes { RowSet::from_range(0..rows) } else { RowSet::default() };
        Proof { proven_false: range(none), proven_true: range(all && !none) }
    }

    pub fn apply(&self, codes: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Mask> {
        let mask = scandal::kernel::eval_codes_mask(codes, &self.hits, ctx)?;
        if self.null == Some(true) {
            let valid = codes.validity()?.execute_mask(codes.len(), ctx)?;
            return Ok(mask | &!valid);
        }
        Ok(mask)
    }
}

impl Dictionary {
    fn new(array: Arc<ArrayRef>) -> Self { Self { array, tests: Mutex::default() } }

    fn finish<R>(array: ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Step<Self, R>> {
        let array = array.execute::<Canonical>(ctx)?.into_array();
        let weight = array.nbytes() as usize;
        Ok(Step::Ready(Self::new(Arc::new(array)), weight))
    }

    pub fn test(&self, condition: &Condition, rows: u64, ctx: &mut ExecutionCtx) -> VortexResult<Option<Verdict>> {
        let id = condition.id();
        let generation = condition.generation();
        let mut tests = self.tests.lock();
        if let Some((_, _, verdict)) = tests.iter().find(|(i, g, _)| (*i, *g) == (id, generation)) {
            return Ok(Some(verdict.clone()));
        }
        // Reuse a previous proof even for a small selection. On a miss,
        // there is no gain from testing more entries than surviving rows.
        if self.array.len() as u64 > rows { return Ok(None) }
        let field = &condition.bindings()[0];
        let hits = condition.filter(&condition.input.trial(field, &self.array, None)?, ctx)?;
        let mut verdict = Verdict { hits, null: None, ancestors: (true, true) };
        for depth in field.nulls() {
            let null = ConstantArray::new(Scalar::null(field.dtype.as_nullable()), 1).into_array();
            let pass = condition.filter(&condition.input.trial(field, &null, Some(depth))?, ctx)?.all_true();
            if depth == field.path.len() {
                verdict.null = Some(pass);
            } else {
                verdict.ancestors.0 &= !pass;
                verdict.ancestors.1 &= pass;
            }
        }
        tests.retain(|(i, _, _)| *i != id);
        tests.push((id, generation, verdict.clone()));
        Ok(Some(verdict))
    }

    pub fn checked(&self, codes: ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        vortex_ensure!(codes.dtype().is_unsigned_int(), "expected unsigned dictionary indices");
        let codes = codes.execute::<PrimitiveArray>(ctx)?;
        let len = self.array.len();
        let in_range = match_each_unsigned_integer_ptype!(codes.ptype(), |I| {
            let slice = codes.as_slice::<I>();
            // Reduce in the native code width. Only inspect validity if
            // an outlier could be the unused payload of a null code.
            (I::MAX as u64) < len as u64
                || slice.iter().copied().max().is_none_or(|i| (i as u64) < len as u64)
                || slice.iter().zip(codes.validity()?.execute_mask(codes.len(), ctx)?.iter())
                    .all(|(&i, ok)| !ok || (i as u64) < len as u64)
        });
        vortex_ensure!(in_range, "dictionary code outside {len} entries");
        Ok(codes.into_array())
    }

    pub fn select(&self, codes: ArrayRef) -> VortexResult<ArrayRef> {
        if self.array.is_empty() {
            return Ok(ConstantArray::new(Scalar::null(self.array.dtype().as_nullable()), codes.len()).into_array());
        }
        Ok(DictArray::try_new(codes, self.array.as_ref().clone())?.into_array())
    }
}
