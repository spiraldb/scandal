mod partial;
pub(crate) use partial::TotalOrderFloatPartial;
use std::fmt;
use vortex_array::IntoArray;
use vortex_array::aggregate_fn::{AggregateArgs, AggregateFnId, AggregateFnVTable};
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::{PValue, Scalar};
use vortex_array::{ArrayRef, Columnar, ExecutionCtx};
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_session::VortexSession;
use vortex_session::registry::CachedId;

/// Options for [`TotalOrderFloatExtremum`] (`f32::total_cmp` / `f64::total_cmp` `MIN` and `MAX`).
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct TotalOrderFloatOpts {
    /// `true` for IEEE-754 `totalOrder` `MAX` (`NaN` greatest), `false` for `MIN` (`-Inf` smallest).
    pub is_max: bool,
    /// `true` when input/output type is `Float32`, `false` for `Float64`.
    pub is_f32: bool,
}

impl fmt::Display for TotalOrderFloatOpts {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}_{}",
            if self.is_max { "max" } else { "min" },
            if self.is_f32 { "f32" } else { "f64" }
        )
    }
}

/// Floating-point extrema for hosts using canonical or bitwise order.
#[derive(Clone, Debug)]
pub struct FloatExtremum<const CANONICAL: bool>;

/// IEEE total order on bit patterns, including NaN signs and payloads.
pub type TotalOrderFloatExtremum = FloatExtremum<false>;
#[allow(non_upper_case_globals)]
pub const TotalOrderFloatExtremum: TotalOrderFloatExtremum = FloatExtremum;

/// All NaNs compare equal above infinity. Both signs of zero compare equal.
pub type CanonicalFloatExtremum = FloatExtremum<true>;
#[allow(non_upper_case_globals)]
pub const CanonicalFloatExtremum: CanonicalFloatExtremum = FloatExtremum;

impl<const CANONICAL: bool> AggregateFnVTable for FloatExtremum<CANONICAL> {
    type Options = TotalOrderFloatOpts;
    type Partial = TotalOrderFloatPartial;

    fn id(&self) -> AggregateFnId {
        static ID: CachedId = CachedId::new("scandal.total_order_float_extremum");
        static CANONICAL_ID: CachedId = CachedId::new("scandal.canonical_float_extremum");
        if CANONICAL { *CANONICAL_ID } else { *ID }
    }

    fn serialize(&self, options: &Self::Options) -> VortexResult<Option<Vec<u8>>> {
        Ok(Some(vec![
            u8::from(options.is_max),
            u8::from(options.is_f32),
        ]))
    }

    fn deserialize(
        &self,
        metadata: &[u8],
        _session: &VortexSession,
    ) -> VortexResult<Self::Options> {
        if metadata.len() != 2 {
            vortex_bail!(
                "invalid TotalOrderFloatOpts metadata length {}",
                metadata.len()
            );
        }
        Ok(TotalOrderFloatOpts {
            is_max: metadata[0] != 0,
            is_f32: metadata[1] != 0,
        })
    }

    fn return_dtype(&self, options: &Self::Options, input_dtype: &DType) -> Option<DType> {
        match input_dtype {
            DType::Primitive(PType::F32, _) if options.is_f32 => {
                Some(DType::Primitive(PType::F32, Nullability::Nullable))
            }
            DType::Primitive(PType::F32 | PType::F64, _) => Some(DType::Primitive(
                if options.is_f32 {
                    PType::F32
                } else {
                    PType::F64
                },
                Nullability::Nullable,
            )),
            _ => None,
        }
    }

    fn partial_dtype(&self, options: &Self::Options, input_dtype: &DType) -> Option<DType> {
        self.return_dtype(options, input_dtype)
    }

    fn empty_partial(
        &self,
        _args: AggregateArgs<'_, Self::Options>,
    ) -> VortexResult<Self::Partial> {
        Ok(TotalOrderFloatPartial::Empty)
    }

    fn partial_from_scalar(
        &self,
        args: AggregateArgs<'_, Self::Options>,
        scalar: &Scalar,
    ) -> VortexResult<Self::Partial> {
        if scalar.is_null() {
            return Ok(TotalOrderFloatPartial::Empty);
        }
        let prim = scalar
            .as_primitive_opt()
            .ok_or_else(|| vortex_err!("expected float scalar, got {}", scalar.dtype()))?;
        match prim.pvalue() {
            Some(PValue::F32(v)) => Ok(if args.options.is_f32 {
                TotalOrderFloatPartial::F32(v)
            } else {
                TotalOrderFloatPartial::F64(f64::from(v))
            }),
            #[expect(clippy::cast_possible_truncation)]
            Some(PValue::F64(v)) => Ok(if args.options.is_f32 {
                TotalOrderFloatPartial::F32(v as f32)
            } else {
                TotalOrderFloatPartial::F64(v)
            }),
            other => vortex_bail!("expected f32/f64 pvalue, got {other:?}"),
        }
    }

    fn merge_partials(
        &self,
        args: AggregateArgs<'_, Self::Options>,
        mut first: Self::Partial,
        second: Self::Partial,
    ) -> VortexResult<Self::Partial> {
        match second {
            TotalOrderFloatPartial::Empty => {}
            TotalOrderFloatPartial::F32(v) => {
                TotalOrderFloatPartial::update_f32(&mut first, v, args.options.is_max, CANONICAL)
            }
            TotalOrderFloatPartial::F64(v) => {
                TotalOrderFloatPartial::update_f64(&mut first, v, args.options.is_max, CANONICAL)
            }
        }
        Ok(first)
    }

    #[expect(clippy::cast_possible_truncation)]
    fn to_scalar(
        &self,
        args: AggregateArgs<'_, Self::Options>,
        partial: &Self::Partial,
    ) -> VortexResult<Scalar> {
        let ptype = if args.options.is_f32 {
            PType::F32
        } else {
            PType::F64
        };
        match *partial {
            TotalOrderFloatPartial::Empty => {
                Ok(Scalar::null(DType::Primitive(ptype, Nullability::Nullable)))
            }
            TotalOrderFloatPartial::F32(v) => Ok(if args.options.is_f32 {
                Scalar::primitive(v, Nullability::Nullable)
            } else {
                Scalar::primitive(f64::from(v), Nullability::Nullable)
            }),
            TotalOrderFloatPartial::F64(v) => Ok(if args.options.is_f32 {
                Scalar::primitive(v as f32, Nullability::Nullable)
            } else {
                Scalar::primitive(v, Nullability::Nullable)
            }),
        }
    }

    fn is_saturated(
        &self,
        _args: AggregateArgs<'_, Self::Options>,
        _partial: &Self::Partial,
    ) -> bool {
        false
    }

    fn accumulate(
        &self,
        args: AggregateArgs<'_, Self::Options>,
        partial: &mut Self::Partial,
        batch: &Columnar,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        let col_arr = match batch {
            Columnar::Canonical(c) => c.clone().into_array(),
            Columnar::Constant(c) => c.clone().into_array(),
        };
        let len = col_arr.len();
        if len == 0 {
            return Ok(());
        }
        let valid_mask = col_arr.validity()?.execute_mask(len, ctx)?;
        let all_valid = valid_mask.all_true();
        let prim = col_arr.execute::<PrimitiveArray>(ctx)?;
        let is_max = args.options.is_max;
        match prim.ptype() {
            PType::F32 => {
                for (idx, &v) in prim.as_slice::<f32>().iter().enumerate() {
                    if all_valid || valid_mask.value(idx) {
                        if args.options.is_f32 {
                            TotalOrderFloatPartial::update_f32(partial, v, is_max, CANONICAL);
                        } else {
                            TotalOrderFloatPartial::update_f64(
                                partial,
                                f64::from(v),
                                is_max,
                                CANONICAL,
                            );
                        }
                    }
                }
            }
            #[expect(clippy::cast_possible_truncation)]
            PType::F64 => {
                for (idx, &v) in prim.as_slice::<f64>().iter().enumerate() {
                    if all_valid || valid_mask.value(idx) {
                        if args.options.is_f32 {
                            TotalOrderFloatPartial::update_f32(
                                partial, v as f32, is_max, CANONICAL,
                            );
                        } else {
                            TotalOrderFloatPartial::update_f64(partial, v, is_max, CANONICAL);
                        }
                    }
                }
            }
            other => vortex_bail!("unexpected ptype {other} for TotalOrderFloatExtremum"),
        }
        Ok(())
    }

    fn finalize(
        &self,
        _args: AggregateArgs<'_, Self::Options>,
        states: ArrayRef,
    ) -> VortexResult<ArrayRef> {
        Ok(states)
    }

    fn finalize_scalar(
        &self,
        args: AggregateArgs<'_, Self::Options>,
        partial: &Self::Partial,
    ) -> VortexResult<Scalar> {
        self.to_scalar(args, partial)
    }
}
