use super::{Handle, State};
use vortex_array::dtype::{DType, PType};
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_bail};
use vortex_expr::{Expression, and_collect, col, eq, gt_eq, is_not_null, lit, lt_eq, not_eq};
use vortex_temporal::datetime::{TimeUnit, Timestamp};

pub(super) struct Range {
    lo: i64,
    hi: i64,
    excluded: Option<i64>,
}

impl Range {
    pub(super) fn predicate(&self, name: &str, dtype: &DType) -> VortexResult<Expression> {
        let input = col(name.to_owned());
        let (min, max, scale) = match dtype {
            DType::Primitive(PType::I8, _) => (i8::MIN as i64, i8::MAX as i64, 1),
            DType::Primitive(PType::I16, _) => (i16::MIN as i64, i16::MAX as i64, 1),
            DType::Primitive(PType::I32, _) => (i32::MIN as i64, i32::MAX as i64, 1),
            DType::Primitive(PType::I64, _) => (i64::MIN, i64::MAX, 1),
            DType::Extension(ext) if ext.is::<Timestamp>() => {
                let scale = match ext.metadata_opt::<Timestamp>().map(|ts| ts.unit) {
                    Some(TimeUnit::Seconds) => 1_000_000,
                    Some(TimeUnit::Milliseconds) => 1_000,
                    Some(TimeUnit::Microseconds) => 1,
                    _ => vortex_bail!("unsupported timestamp unit"),
                };
                (i64::MIN, i64::MAX, scale)
            }
            _ => vortex_bail!("unsupported range type {dtype}"),
        };
        // Round inward even before the epoch. Only exact ticks can be excluded.
        let lo = (self.lo.div_euclid(scale) + i64::from(self.lo % scale != 0)).max(min);
        let hi = self.hi.div_euclid(scale).min(max);
        let excluded = self.excluded.filter(|x| x % scale == 0).map(|x| x / scale);
        if lo > hi || (lo == hi && excluded == Some(lo)) {
            return Ok(lit(false));
        }
        let value = |x: i64| match dtype {
            DType::Extension(ext) => Ok(lit(Scalar::extension_ref(
                ext.clone(),
                Scalar::from(x).cast(ext.storage_dtype())?,
            ))),
            _ => Scalar::from(x).cast(dtype).map(lit),
        };
        if lo == hi {
            return Ok(eq(input, value(lo)?));
        }
        let mut terms = Vec::new();
        if lo > min {
            terms.push(gt_eq(input.clone(), value(lo)?));
        }
        if hi < max {
            terms.push(lt_eq(input.clone(), value(hi)?));
        }
        if let Some(x) = excluded.filter(|x| (lo..=hi).contains(x)) {
            terms.push(not_eq(input.clone(), value(x)?));
        }
        Ok(and_collect(terms).unwrap_or_else(|| is_not_null(input)))
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn scandal_range(
    h: &mut Handle,
    i: usize,
    lo: i64,
    hi: i64,
    has_exclusion: i32,
    excluded: i64,
) -> i32 {
    h.call(|h| {
        if !matches!(h.state, State::Opening(_)) || i >= h.names.len() {
            vortex_bail!("invalid range condition")
        }
        h.filters.push(super::Filter::Range(
            i,
            Range {
                lo,
                hi,
                excluded: (has_exclusion != 0).then_some(excluded),
            },
        ));
        Ok(0)
    })
}
