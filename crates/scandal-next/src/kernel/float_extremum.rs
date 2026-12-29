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
    pub(crate) fn update_f32(slot: &mut TotalOrderFloatPartial, v: f32, is_max: bool) {
        match slot {
            TotalOrderFloatPartial::Empty => *slot = TotalOrderFloatPartial::F32(v),
            TotalOrderFloatPartial::F32(cur) => {
                if (is_max && v.total_cmp(cur).is_gt()) || (!is_max && v.total_cmp(cur).is_lt()) {
                    *cur = v;
                }
            }
            TotalOrderFloatPartial::F64(cur) => {
                let vf = f64::from(v);
                if (is_max && vf.total_cmp(cur).is_gt()) || (!is_max && vf.total_cmp(cur).is_lt()) {
                    *cur = vf;
                }
            }
        }
    }

    pub(crate) fn update_f64(slot: &mut TotalOrderFloatPartial, v: f64, is_max: bool) {
        match slot {
            TotalOrderFloatPartial::Empty => *slot = TotalOrderFloatPartial::F64(v),
            TotalOrderFloatPartial::F64(cur) => {
                if (is_max && v.total_cmp(cur).is_gt()) || (!is_max && v.total_cmp(cur).is_lt()) {
                    *cur = v;
                }
            }
            TotalOrderFloatPartial::F32(cur) => {
                let cur64 = f64::from(*cur);
                let next = if (is_max && v.total_cmp(&cur64).is_gt())
                    || (!is_max && v.total_cmp(&cur64).is_lt())
                {
                    v
                } else {
                    cur64
                };
                *slot = TotalOrderFloatPartial::F64(next);
            }
        }
    }
}
