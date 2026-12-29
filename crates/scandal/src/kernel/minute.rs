//! SQL minute keys on unzoned timestamp storage.
use std::fmt;
use vortex_array::arrays::extension::ExtensionArrayExt;
use vortex_array::arrays::{ExtensionArray, PrimitiveArray};
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::kernel::SupportsFn;
use vortex_array::scalar_fn::{Arity, ChildName, ExecutionArgs, ScalarFnId, ScalarFnVTable};
use vortex_array::stats::{Precision, Stat};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_buffer::{BitBuffer, BufferMut};
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_session::VortexSession;
use vortex_session::registry::CachedId;
use vortex_temporal::datetime::{TimeUnit, Timestamp};

#[derive(Clone, Debug)]
pub struct Minute;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum MinuteOp {
    Extract,
    Truncate,
}

impl fmt::Display for MinuteOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

pub(super) fn ticks(dtype: &DType) -> Option<i64> {
    let DType::Extension(ext) = dtype else {
        return None;
    };
    let timestamp = ext.metadata_opt::<Timestamp>()?;
    if timestamp.tz.is_some() {
        return None;
    }
    Some(match timestamp.unit {
        TimeUnit::Seconds => 60,
        TimeUnit::Milliseconds => 60_000,
        TimeUnit::Microseconds => 60_000_000,
        TimeUnit::Nanoseconds => 60_000_000_000,
        _ => return None,
    })
}

#[cfg(test)]
thread_local! { pub(crate) static CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

impl ScalarFnVTable for Minute {
    type Options = MinuteOp;

    fn id(&self) -> ScalarFnId {
        static ID: CachedId = CachedId::new("scandal.minute");
        *ID
    }

    fn serialize(&self, op: &MinuteOp) -> VortexResult<Option<Vec<u8>>> {
        Ok(Some(vec![match op {
            MinuteOp::Extract => 0,
            MinuteOp::Truncate => 1,
        }]))
    }

    fn deserialize(&self, bytes: &[u8], _: &VortexSession) -> VortexResult<MinuteOp> {
        match bytes {
            [0] => Ok(MinuteOp::Extract),
            [1] => Ok(MinuteOp::Truncate),
            _ => vortex_bail!("invalid minute operation"),
        }
    }

    fn arity(&self, _: &MinuteOp) -> Arity {
        Arity::Exact(1)
    }

    fn child_name(&self, _: &MinuteOp, _: usize) -> ChildName {
        ChildName::from("timestamp")
    }

    fn is_infallible(&self, _: &MinuteOp) -> bool {
        false
    }

    fn return_dtype(&self, op: &MinuteOp, args: &[DType]) -> VortexResult<DType> {
        let [dtype] = args else {
            vortex_bail!("expected one timestamp")
        };
        if ticks(dtype).is_none() {
            vortex_bail!("expected unzoned timestamp")
        }
        Ok(match op {
            MinuteOp::Extract => DType::Primitive(PType::I64, Nullability::Nullable),
            MinuteOp::Truncate => dtype.clone(),
        })
    }

    fn supports(&self, _: SupportsFn<'_>, op: &MinuteOp, args: &[DType]) -> bool {
        self.return_dtype(op, args).is_ok()
    }

    fn execute(
        &self,
        op: &MinuteOp,
        args: &dyn ExecutionArgs,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        #[cfg(test)]
        CALLS.set(CALLS.get() + 1);
        let input = args.get(0)?;
        let keys = op.ordinals(input.clone(), ctx)?;
        op.restore(keys, input.dtype(), ctx)
    }
}

impl MinuteOp {
    /// Preserve infinities as sentinel ordinals. No finite quotient can
    /// collide with them. Restore the timestamp scale only after grouping.
    pub(super) fn ordinals(
        self,
        input: ArrayRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let unit = ticks(input.dtype()).ok_or_else(|| vortex_err!("expected timestamp"))?;
        let Canonical::Extension(ext) = input.execute::<Canonical>(ctx)? else {
            unreachable!()
        };
        let values = ext.storage_array().clone().execute::<PrimitiveArray>(ctx)?;
        let xs = values.as_slice::<i64>();
        let validity = values.validity()?;
        let finite = xs.iter().all(|&x| x != i64::MAX && x != -i64::MAX);
        let mut result = ctx.allocator().with_capacity::<i64>(xs.len());
        match unit {
            60 => self.divide::<60>(xs, &mut result),
            60_000 => self.divide::<60_000>(xs, &mut result),
            60_000_000 => self.divide::<60_000_000>(xs, &mut result),
            60_000_000_000 => self.divide::<60_000_000_000>(xs, &mut result),
            _ => unreachable!(),
        };
        let validity = match self {
            Self::Extract if finite => match validity {
                Validity::NonNullable => Validity::AllValid,
                v => v,
            },
            Self::Extract => {
                let mask = validity.execute_mask(xs.len(), ctx)?;
                Validity::from(BitBuffer::collect_bool_in(
                    xs.len(),
                    |i| mask.value(i) && xs[i] != i64::MAX && xs[i] != -i64::MAX,
                    ctx.allocator().clone(),
                ))
            }
            Self::Truncate => {
                if !finite {
                    for (&x, value) in xs.iter().zip(result.iter_mut()) {
                        if x == i64::MAX || x == -i64::MAX {
                            *value = x;
                        }
                    }
                }
                validity
            }
        };
        let array = PrimitiveArray::new(result.freeze(), validity).into_array();
        if self == Self::Extract {
            array.statistics().set(Stat::Min, Precision::inexact(0i64));
            array.statistics().set(Stat::Max, Precision::inexact(59i64));
        }
        Ok(array)
    }

    fn divide<const UNIT: i64>(self, xs: &[i64], result: &mut BufferMut<i64>) {
        let minutes = xs.iter().map(|&x| x.div_euclid(UNIT));
        match self {
            Self::Extract => result.extend(minutes.map(|x| x.rem_euclid(60))),
            Self::Truncate => result.extend(minutes),
        }
    }

    pub(super) fn restore(
        self,
        keys: ArrayRef,
        dtype: &DType,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        if self == Self::Extract {
            return Ok(keys);
        }
        let DType::Extension(ext) = dtype else {
            vortex_bail!("expected timestamp")
        };
        let unit = ticks(dtype).ok_or_else(|| vortex_err!("expected timestamp"))?;
        let values = keys.execute::<PrimitiveArray>(ctx)?;
        let validity = values.validity()?;
        let mask = validity.execute_mask(values.len(), ctx)?;
        let mut result = ctx.allocator().with_capacity::<i64>(values.len());
        for (i, &v) in values.as_slice::<i64>().iter().enumerate() {
            result.push(if v == i64::MAX || v == -i64::MAX || !mask.value(i) {
                v
            } else {
                v.checked_mul(unit)
                    .ok_or_else(|| vortex_err!("timestamp overflow"))?
            });
        }
        let storage = PrimitiveArray::new(result.freeze(), validity).into_array();
        Ok(ExtensionArray::try_new(ext.clone(), storage)?.into_array())
    }
}
