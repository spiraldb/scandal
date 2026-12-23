use vortex_array::arrays::{PrimitiveArray, VarBinViewArray};
use vortex_array::dtype::{DType, Nullability};
use vortex_array::scalar::Scalar;
use vortex_array::{ExecutionCtx, IntoArray};
use vortex_error::VortexResult;
use vortex_session::VortexSession;

use crate::plan::ZoneBounds;

#[test]
fn overlapping_windows_count_each_physical_zone_once() {
    let bounds = ZoneBounds::Fixed {
        rows_per_zone: 4,
        row_count: 16,
    };
    assert!(bounds.ranking_zones(&[0..2, 1..4], 7, false).is_none());
    let zones = bounds
        .ranking_zones(&[12..16, 2..6, 1..5], 7, true)
        .unwrap();
    assert_eq!(zones.zones, [7, 8, 10]);
}

#[test]
fn split_threshold_matches_known_non_leaders() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let bounds = ZoneBounds::Fixed {
        rows_per_zone: 1,
        row_count: 5,
    };
    // Exhaust all five-zone combinations of unknown, low and high bounds.
    for mut code in 0..3_usize.pow(5) {
        let values: [_; 5] = std::array::from_fn(|_| {
            let value = [None, Some(0_i32), Some(1)][code % 3];
            code /= 3;
            value
        });
        let ints = PrimitiveArray::from_option_iter(values).into_array();
        let bytes = VarBinViewArray::from_iter(
            values.map(|v| v.map(|i| if i == 0 { "" } else { "alpha" })),
            DType::Utf8(Nullability::Nullable),
        )
        .into_array();
        for count in [4, 5] {
            for upper in [false, true] {
                let zones = bounds.ranking_zones(&[0..2, 2..count], 0, upper).unwrap();
                let active = &values[..count as usize];
                let known = active.iter().flatten();
                let best = if upper { known.max() } else { known.min() };
                let worse = active.iter().flatten().filter(|&v| Some(v) != best).count();
                let expected = worse * 2 >= active.len();
                assert_eq!(zones.should_split_column(ints.clone(), &mut ctx)?, expected);
                assert_eq!(
                    zones.should_split_column(bytes.clone(), &mut ctx)?,
                    expected
                );
                assert_eq!(
                    zones.should_split_scalars(|z| Ok(values[z].map(Scalar::from)))?,
                    expected
                );
            }
        }
    }
    Ok(())
}
