/// Partial state for total-order floating-point extrema.
#[derive(Copy, Clone, Debug)]
pub enum TotalOrderFloatPartial {
    /// No non-null values observed yet.
    Empty,
    /// Best `f32` value observed so far under `f32::total_cmp`.
    F32(f32),
    /// Best `f64` value observed so far under `f64::total_cmp`.
    F64(f64),
}

impl TotalOrderFloatPartial {
    #[inline]
    pub(crate) fn choose_f32(a: f32, b: f32, max: bool, canonical: bool) -> f32 {
        let take = if canonical {
            if max {
                b > a || b.is_nan()
            } else {
                b < a || a.is_nan()
            }
        } else {
            b.total_cmp(&a).is_gt() == max
        };
        if take { b } else { a }
    }

    #[inline]
    pub(crate) fn choose_f64(a: f64, b: f64, max: bool, canonical: bool) -> f64 {
        let take = if canonical {
            if max {
                b > a || b.is_nan()
            } else {
                b < a || a.is_nan()
            }
        } else {
            b.total_cmp(&a).is_gt() == max
        };
        if take { b } else { a }
    }

    pub(crate) fn update_f32(&mut self, v: f32, max: bool, canonical: bool) {
        *self = match *self {
            Self::Empty => Self::F32(v),
            Self::F32(a) => Self::F32(Self::choose_f32(a, v, max, canonical)),
            Self::F64(a) => Self::F64(Self::choose_f64(a, f64::from(v), max, canonical)),
        };
    }

    pub(crate) fn update_f64(&mut self, v: f64, max: bool, canonical: bool) {
        *self = Self::F64(match *self {
            Self::Empty => v,
            Self::F32(a) => Self::choose_f64(f64::from(a), v, max, canonical),
            Self::F64(a) => Self::choose_f64(a, v, max, canonical),
        });
    }
}
