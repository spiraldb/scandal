//! SQL minute keys on unzoned timestamp storage.
use std::fmt;
use vortex_array::arrays::{ExtensionArray, PrimitiveArray};
use vortex_array::arrays::extension::ExtensionArrayExt;
use vortex_array::dtype::{DType, PType, Nullability};
use vortex_array::validity::Validity;
use vortex_array::kernel::SupportsFn;
use vortex_array::scalar_fn::{Arity, ChildName, ExecutionArgs, ScalarFnId, ScalarFnVTable};
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_buffer::Buffer;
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

fn ticks(dtype: &DType) -> Option<i64> {
    let DType::Extension(ext) = dtype else { return None };
    let timestamp = ext.metadata_opt::<Timestamp>()?;
    if timestamp.tz.is_some() { return None; }
    Some(match timestamp.unit {
        TimeUnit::Seconds => 60,
        TimeUnit::Milliseconds => 60_000,
        TimeUnit::Microseconds => 60_000_000,
        TimeUnit::Nanoseconds => 60_000_000_000,
        _ => return None,
    })
}

impl ScalarFnVTable for Minute {
    type Options = MinuteOp;

    fn id(&self) -> ScalarFnId {
        static ID: CachedId = CachedId::new("scandal.minute");
        *ID
    }

    fn serialize(&self, _: &MinuteOp) -> VortexResult<Option<Vec<u8>>> { Ok(None) }

    fn deserialize(&self, _: &[u8], _: &VortexSession) -> VortexResult<MinuteOp> {
        vortex_bail!("minute is bound by the host")
    }

    fn arity(&self, _: &MinuteOp) -> Arity { Arity::Exact(1) }

    fn child_name(&self, _: &MinuteOp, _: usize) -> ChildName { ChildName::from("timestamp") }

    fn is_infallible(&self, _: &MinuteOp) -> bool { false }

    fn return_dtype(&self, op: &MinuteOp, args: &[DType]) -> VortexResult<DType> {
        let [dtype] = args else { vortex_bail!("expected one timestamp") };
        if ticks(dtype).is_none() { vortex_bail!("expected unzoned timestamp") }
        Ok(match op {
            MinuteOp::Extract => DType::Primitive(PType::I64, Nullability::Nullable),
            MinuteOp::Truncate => dtype.clone(),
        })
    }

    fn supports(&self, _: SupportsFn<'_>, op: &MinuteOp, args: &[DType]) -> bool {
        self.return_dtype(op, args).is_ok()
    }

    fn execute(&self, op: &MinuteOp, args: &dyn ExecutionArgs, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let input = args.get(0)?;
        let minute = ticks(input.dtype()).ok_or_else(|| vortex_err!("expected timestamp"))?;
        let DType::Extension(dtype) = input.dtype().clone() else { unreachable!() };
        let Canonical::Extension(ext) = input.execute::<Canonical>(ctx)? else { unreachable!() };
        let values = ext.storage_array().clone().execute::<PrimitiveArray>(ctx)?;
        let validity = values.validity()?;
        let mask = validity.execute_mask(values.len(), ctx)?;
        let mut out = Vec::with_capacity(values.len());
        for (i, &v) in values.as_slice::<i64>().iter().enumerate() {
            // DuckDB reserves the endpoints for infinite timestamps.
            if !mask.value(i) || v == i64::MAX || v == -i64::MAX {
                out.push(v);
                continue;
            }
            let minutes = v.div_euclid(minute);
            out.push(match op {
                MinuteOp::Extract => minutes.rem_euclid(60),
                MinuteOp::Truncate => minutes.checked_mul(minute).ok_or_else(|| vortex_err!("timestamp overflow"))?,
            });
        }
        let validity = match op {
            MinuteOp::Extract => Validity::from_iter(values.as_slice::<i64>().iter().enumerate()
                .map(|(i, &v)| mask.value(i) && v != i64::MAX && v != -i64::MAX)),
            MinuteOp::Truncate => validity,
        };
        let array = PrimitiveArray::new(Buffer::from(out), validity).into_array();
        match op {
            MinuteOp::Extract => Ok(array),
            MinuteOp::Truncate => Ok(ExtensionArray::try_new(dtype, array)?.into_array()),
        }
    }
}
