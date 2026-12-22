use vortex_array::arrays::PrimitiveArray;
use vortex_array::{ExecutionCtx, IntoArray};
use vortex_error::VortexResult;

use super::{MergeRecipe, PayloadCombineMode, assemble_prim};
use crate::scan::worker::WORKER_SESSION;

#[test]
fn combined_rows_across_chunk_boundaries_preserve_masks_and_cursors() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    let mut recipe = MergeRecipe::default();
    let mut counts = [0; 2];
    let mut indices = [Vec::new(), Vec::new()];
    let mut entries = Vec::new();
    for group in [
        &[(0, 0)][..],
        &[(0, 1), (0, 2), (1, 0)],
        &[(0, 3), (1, 1)],
        &[(1, 2)],
        &[(0, 4)],
    ] {
        recipe.push_group(
            group.iter().copied(),
            &[None, None],
            &mut counts,
            &mut indices,
            &mut entries,
        );
    }
    for (fourth, right, expected) in [
        (
            Some(4_i32),
            [Some(10_i32), Some(20)],
            [Some(1), Some(15), Some(24), Some(30), Some(5)],
        ),
        (
            None,
            [Some(10), Some(20)],
            [Some(1), Some(15), Some(20), Some(30), Some(5)],
        ),
        (
            None,
            [None, None],
            [Some(1), Some(5), None, Some(30), Some(5)],
        ),
    ] {
        let left = [
            PrimitiveArray::from_iter([1_i32, 2]).into_array(),
            PrimitiveArray::from_option_iter([Some(3_i32), fourth, Some(5)]).into_array(),
        ];
        let right = [
            PrimitiveArray::from_option_iter(right).into_array(),
            PrimitiveArray::from_iter([30_i32]).into_array(),
        ];
        let output = assemble_prim(
            &[&left, &right],
            &recipe,
            recipe.out_len(),
            true,
            PayloadCombineMode::SumNumeric,
            &mut ctx,
            i32::wrapping_add,
        )?;
        let mask = output.validity()?.execute_mask(output.len(), &mut ctx)?;
        let values = output.execute::<PrimitiveArray>(&mut ctx)?;
        let actual = values
            .as_slice::<i32>()
            .iter()
            .enumerate()
            .map(|(i, &v)| mask.value(i).then_some(v))
            .collect::<Vec<_>>();
        assert_eq!(actual, expected);
    }
    Ok(())
}
