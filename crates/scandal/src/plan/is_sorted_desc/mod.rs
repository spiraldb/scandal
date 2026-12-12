//! [`IsSortedDescending`]: the descending twin of Vortex's built-in `IsSorted` aggregate.
//!
//! File formats use it to answer the plan-time question "are the rows of this zone proven sorted
//! descending?" (e.g. Parquet row groups that declare a descending sorting column), alongside
//! Vortex's `IsSorted` for ascending order.

#[cfg(test)]
mod tests;

use std::cmp::Ordering;
use std::sync::LazyLock;

use vortex_array::aggregate_fn::fns::is_sorted::IsSortedOptions;
use vortex_array::aggregate_fn::{AggregateArgs, AggregateFnId, AggregateFnVTable};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, FieldNames, Nullability, StructFields};
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, Columnar, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_session::VortexSession;
use vortex_session::registry::CachedId;

static NAMES: LazyLock<FieldNames> =
    LazyLock::new(|| FieldNames::from(["is_sorted", "first_value", "last_value"]));

/// Host aggregate returning `Bool(NonNullable)`: `true` iff the input is in non-increasing order
/// (strictly decreasing when [`IsSortedOptions::strict`]).
///
/// Nulls follow Vortex `IsSorted` exactly, mirrored: `IsSorted` orders null before every value,
/// so an input is sorted descending iff its reverse is sorted ascending. Concretely, nulls must
/// all trail the non-null values; under `strict` at most one null is allowed (two nulls compare
/// equal). Empty and single-row inputs are sorted.
///
/// The partial is a nullable struct `{is_sorted, first_value, last_value}` (null = no rows seen),
/// so partials from consecutive chunks merge by checking the boundary between them.
///
/// Bind with `IsSortedDescending.bind(IsSortedOptions { strict: false })`.
#[derive(Clone, Debug)]
pub struct IsSortedDescending;

/// Partial state for [`IsSortedDescending`].
#[derive(Clone, Debug)]
pub struct IsSortedDescendingPartial {
    is_sorted: bool,
    /// `(first, last)` rows seen (each possibly a null scalar); `None` when no rows were seen.
    bounds: Option<(Scalar, Scalar)>,
}

impl IsSortedDescendingPartial {
    const EMPTY: Self = Self {
        is_sorted: true,
        bounds: None,
    };

    /// Appends a partial covering the rows immediately after `self`'s rows.
    fn append(self, next: Self, strict: bool) -> Self {
        let is_sorted = self.is_sorted && next.is_sorted;
        match (self.bounds, next.bounds) {
            (None, bounds) | (bounds, None) => Self { is_sorted, bounds },
            (Some((first, last)), Some((next_first, next_last))) => Self {
                is_sorted: is_sorted && descends(&last, &next_first, strict),
                bounds: Some((first, next_last)),
            },
        }
    }
}

/// Whether `next` may directly follow `prev` in descending order, nulls ordered lowest.
fn descends(prev: &Scalar, next: &Scalar, strict: bool) -> bool {
    match (prev.is_null(), next.is_null()) {
        (true, true) => !strict,
        (true, false) => false,
        (false, true) => true,
        (false, false) => match prev.partial_cmp(next) {
            Some(Ordering::Greater) => true,
            Some(Ordering::Equal) => !strict,
            Some(Ordering::Less) | None => false,
        },
    }
}

fn partial_dtype(input_dtype: &DType) -> DType {
    DType::Struct(
        StructFields::new(
            NAMES.clone(),
            vec![
                DType::Bool(Nullability::NonNullable),
                input_dtype.as_nullable(),
                input_dtype.as_nullable(),
            ],
        ),
        Nullability::Nullable,
    )
}

impl AggregateFnVTable for IsSortedDescending {
    type Options = IsSortedOptions;
    type Partial = IsSortedDescendingPartial;

    fn id(&self) -> AggregateFnId {
        static ID: CachedId = CachedId::new("scandal.is_sorted_descending");
        *ID
    }

    fn serialize(&self, options: &Self::Options) -> VortexResult<Option<Vec<u8>>> {
        Ok(Some(vec![u8::from(options.strict)]))
    }

    fn deserialize(
        &self,
        metadata: &[u8],
        _session: &VortexSession,
    ) -> VortexResult<Self::Options> {
        match metadata {
            [0] => Ok(IsSortedOptions { strict: false }),
            [1] => Ok(IsSortedOptions { strict: true }),
            _ => vortex_bail!("invalid IsSortedDescending options: expected one boolean byte"),
        }
    }

    fn return_dtype(&self, _options: &Self::Options, input_dtype: &DType) -> Option<DType> {
        match input_dtype {
            DType::Bool(_)
            | DType::Primitive(..)
            | DType::Decimal(..)
            | DType::Utf8(_)
            | DType::Binary(_) => Some(DType::Bool(Nullability::NonNullable)),
            _ => None,
        }
    }

    fn partial_dtype(&self, options: &Self::Options, input_dtype: &DType) -> Option<DType> {
        self.return_dtype(options, input_dtype)
            .map(|_| partial_dtype(input_dtype))
    }

    fn empty_partial(
        &self,
        _args: AggregateArgs<'_, Self::Options>,
    ) -> VortexResult<Self::Partial> {
        Ok(IsSortedDescendingPartial::EMPTY)
    }

    fn partial_from_scalar(
        &self,
        _args: AggregateArgs<'_, Self::Options>,
        scalar: &Scalar,
    ) -> VortexResult<Self::Partial> {
        if scalar.is_null() {
            return Ok(IsSortedDescendingPartial::EMPTY);
        }
        let fields = scalar.as_struct();
        let field = |idx: usize| {
            fields
                .field_by_idx(idx)
                .ok_or_else(|| vortex_err!("IsSortedDescending partial missing field {idx}"))
        };
        Ok(IsSortedDescendingPartial {
            is_sorted: field(0)?.as_bool().value().unwrap_or(false),
            bounds: Some((field(1)?, field(2)?)),
        })
    }

    fn merge_partials(
        &self,
        args: AggregateArgs<'_, Self::Options>,
        acc: Self::Partial,
        partial: Self::Partial,
    ) -> VortexResult<Self::Partial> {
        Ok(acc.append(partial, args.options.strict))
    }

    fn to_scalar(
        &self,
        args: AggregateArgs<'_, Self::Options>,
        partial: &Self::Partial,
    ) -> VortexResult<Scalar> {
        let dtype = args.partial_dtype.clone();
        Ok(match &partial.bounds {
            None => Scalar::null(dtype),
            Some((first, last)) => Scalar::struct_(
                dtype,
                vec![
                    Scalar::bool(partial.is_sorted, Nullability::NonNullable),
                    first.clone(),
                    last.clone(),
                ],
            ),
        })
    }

    fn is_saturated(
        &self,
        _args: AggregateArgs<'_, Self::Options>,
        partial: &Self::Partial,
    ) -> bool {
        !partial.is_sorted
    }

    fn accumulate(
        &self,
        args: AggregateArgs<'_, Self::Options>,
        partial: &mut Self::Partial,
        batch: &Columnar,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        let array = match batch {
            Columnar::Canonical(c) => c.clone().into_array(),
            Columnar::Constant(c) => c.clone().into_array(),
        };
        let strict = args.options.strict;
        // Not a hot path: compare adjacent rows as scalars, stopping at the first violation.
        let mut batch_sorted = true;
        let mut prev: Option<Scalar> = None;
        for idx in 0..array.len() {
            let value = array.execute_scalar(idx, ctx)?.into_nullable();
            if let Some(prev) = &prev
                && !descends(prev, &value, strict)
            {
                batch_sorted = false;
                break;
            }
            prev = Some(value);
        }
        let Some(first) = (!array.is_empty())
            .then(|| array.execute_scalar(0, ctx))
            .transpose()?
        else {
            return Ok(());
        };
        let last = array.execute_scalar(array.len() - 1, ctx)?;
        let chunk = IsSortedDescendingPartial {
            is_sorted: batch_sorted,
            bounds: Some((first.into_nullable(), last.into_nullable())),
        };
        *partial =
            std::mem::replace(partial, IsSortedDescendingPartial::EMPTY).append(chunk, strict);
        Ok(())
    }

    fn finalize(
        &self,
        _args: AggregateArgs<'_, Self::Options>,
        partials: ArrayRef,
    ) -> VortexResult<ArrayRef> {
        // A null partial is an empty group, which is vacuously sorted.
        partials.get_item(NAMES[0].clone())?.fill_null(true)
    }

    fn finalize_scalar(
        &self,
        _args: AggregateArgs<'_, Self::Options>,
        partial: &Self::Partial,
    ) -> VortexResult<Scalar> {
        Ok(Scalar::bool(partial.is_sorted, Nullability::NonNullable))
    }
}
