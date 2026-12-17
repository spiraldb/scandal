// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Pure compressed-domain string filter kernels over `VarBinViewArray`.
//!
//! Exploits `BinaryView`'s length, 4-byte inline prefix, and `<= 12`-byte inline
//! representation to reject non-matching rows without dereferencing out-of-line
//! string buffers.

use memchr::memmem::Finder;
use vortex_array::arrays::VarBinView;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::varbinview::BinaryView;
use vortex_array::validity::Validity;
use vortex_array::{ArrayView, ExecutionCtx};
use vortex_error::{VortexResult, vortex_err};
use vortex_mask::Mask;

#[inline]
fn view_bytes<'a>(view: &'a BinaryView, buffers: &'a [&'a [u8]]) -> VortexResult<&'a [u8]> {
    if view.is_inlined() {
        Ok(view.as_inlined().value())
    } else {
        let v = view.as_view();
        let buf = buffers.get(v.buffer_index as usize).ok_or_else(|| {
            vortex_err!("VarBinView buffer_index {} out of bounds", v.buffer_index)
        })?;
        let start = v.offset as usize;
        let end = start
            .checked_add(v.size as usize)
            .ok_or_else(|| vortex_err!("VarBinView slice end overflow"))?;
        buf.get(start..end)
            .ok_or_else(|| vortex_err!("VarBinView slice {start}..{end} out of bounds"))
    }
}

fn apply_validity(
    matches: Vec<bool>,
    validity: &Validity,
    len: usize,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<Mask> {
    let mut mask = Mask::from_iter(matches);
    match validity {
        Validity::NonNullable | Validity::AllValid => Ok(mask),
        Validity::AllInvalid => Ok(Mask::new_false(len)),
        Validity::Array(arr) => {
            let valid_mask = arr
                .clone()
                .execute::<vortex_array::arrays::BoolArray>(exec_ctx)?
                .to_mask_fill_null_false(exec_ctx)?;
            mask = &mask & &valid_mask;
            Ok(mask)
        }
    }
}

/// Evaluates `col == needle` directly on `VarBinView` views.
pub fn varbinview_eq_mask(
    arr: ArrayView<'_, VarBinView>,
    needle: &[u8],
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<Mask> {
    let len = arr.len();
    if len == 0 {
        return Ok(Mask::new_false(0));
    }
    let views = arr.views();
    let needle_len = needle.len();
    let mut matches = vec![false; len];

    if needle_len <= BinaryView::MAX_INLINED_SIZE {
        for (i, view) in views.iter().enumerate() {
            if (view.len() as usize) == needle_len && view.is_inlined() {
                matches[i] = view.as_inlined().value() == needle;
            }
        }
    } else {
        let mut prefix_bytes = [0u8; 4];
        prefix_bytes.copy_from_slice(&needle[..4]);
        let buffers: Vec<&[u8]> = arr
            .data_buffers()
            .iter()
            .map(|b| b.as_host().as_slice())
            .collect();
        for (i, view) in views.iter().enumerate() {
            if (view.len() as usize) == needle_len && !view.is_inlined() {
                let v = view.as_view();
                if v.prefix == prefix_bytes {
                    let bytes = view_bytes(view, &buffers)?;
                    matches[i] = bytes == needle;
                }
            }
        }
    }

    apply_validity(matches, &arr.validity()?, len, exec_ctx)
}

/// Evaluates `col LIKE 'prefix%'` (literal prefix, no wildcards) directly on `VarBinViewArray` views.
pub fn varbinview_prefix_mask(
    arr: ArrayView<'_, VarBinView>,
    prefix: &[u8],
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<Mask> {
    let len = arr.len();
    if len == 0 {
        return Ok(Mask::new_false(0));
    }
    let prefix_len = prefix.len();
    if prefix_len == 0 {
        let matches = vec![true; len];
        return apply_validity(matches, &arr.validity()?, len, exec_ctx);
    }

    let views = arr.views();
    let mut matches = vec![false; len];

    if prefix_len <= 4 {
        for (i, view) in views.iter().enumerate() {
            if (view.len() as usize) < prefix_len {
                continue;
            }
            if view.is_inlined() {
                matches[i] = &view.as_inlined().value()[..prefix_len] == prefix;
            } else {
                matches[i] = &view.as_view().prefix[..prefix_len] == prefix;
            }
        }
    } else {
        let mut prefix4 = [0u8; 4];
        prefix4.copy_from_slice(&prefix[..4]);
        let buffers: Vec<&[u8]> = arr
            .data_buffers()
            .iter()
            .map(|b| b.as_host().as_slice())
            .collect();
        for (i, view) in views.iter().enumerate() {
            if (view.len() as usize) < prefix_len {
                continue;
            }
            if view.is_inlined() {
                matches[i] = &view.as_inlined().value()[..prefix_len] == prefix;
            } else {
                let v = view.as_view();
                if v.prefix == prefix4 {
                    let bytes = view_bytes(view, &buffers)?;
                    matches[i] = &bytes[..prefix_len] == prefix;
                }
            }
        }
    }

    apply_validity(matches, &arr.validity()?, len, exec_ctx)
}

/// Evaluates `col LIKE '%substr%'` (literal substring, no wildcards) directly on `VarBinViewArray` views.
pub fn varbinview_contains_mask(
    arr: ArrayView<'_, VarBinView>,
    substr: &[u8],
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<Mask> {
    let len = arr.len();
    if len == 0 {
        return Ok(Mask::new_false(0));
    }
    let substr_len = substr.len();
    if substr_len == 0 {
        let matches = vec![true; len];
        return apply_validity(matches, &arr.validity()?, len, exec_ctx);
    }

    let finder = Finder::new(substr);
    let views = arr.views();
    let buffers: Vec<&[u8]> = arr
        .data_buffers()
        .iter()
        .map(|b| b.as_host().as_slice())
        .collect();
    let mut matches = vec![false; len];

    for (i, view) in views.iter().enumerate() {
        if (view.len() as usize) < substr_len {
            continue;
        }
        let bytes = view_bytes(view, &buffers)?;
        matches[i] = finder.find(bytes).is_some();
    }

    apply_validity(matches, &arr.validity()?, len, exec_ctx)
}

#[cfg(test)]
mod tests {
    use super::*;
    use vortex_array::IntoArray;
    use vortex_array::arrays::VarBinViewArray;

    fn test_ctx() -> ExecutionCtx {
        ExecutionCtx::new(crate::compile::EvidenceEvaluator::default_session().clone())
    }

    #[test]
    fn test_varbinview_eq_prefix_contains() -> VortexResult<()> {
        let mut ctx = test_ctx();
        let arr = VarBinViewArray::from_iter_nullable_str([
            Some("hello"),
            Some("hello_world_long_string"),
            Some("world_hello_long_string"),
            None,
            Some("hell"),
            Some("HELLO_WORLD_LONG_STRING"),
        ]);

        let eq_short = varbinview_eq_mask(arr.as_view(), b"hello", &mut ctx)?;
        assert_eq!(
            eq_short.to_bit_buffer().iter().collect::<Vec<_>>(),
            vec![true, false, false, false, false, false]
        );

        let eq_long = varbinview_eq_mask(arr.as_view(), b"hello_world_long_string", &mut ctx)?;
        assert_eq!(
            eq_long.to_bit_buffer().iter().collect::<Vec<_>>(),
            vec![false, true, false, false, false, false]
        );

        let pfx_short = varbinview_prefix_mask(arr.as_view(), b"hell", &mut ctx)?;
        assert_eq!(
            pfx_short.to_bit_buffer().iter().collect::<Vec<_>>(),
            vec![true, true, false, false, true, false]
        );

        let pfx_long = varbinview_prefix_mask(arr.as_view(), b"hello_world", &mut ctx)?;
        assert_eq!(
            pfx_long.to_bit_buffer().iter().collect::<Vec<_>>(),
            vec![false, true, false, false, false, false]
        );

        let contains = varbinview_contains_mask(arr.as_view(), b"hello", &mut ctx)?;
        assert_eq!(
            contains.to_bit_buffer().iter().collect::<Vec<_>>(),
            vec![true, true, true, false, false, false]
        );

        let _ = arr.into_array();
        Ok(())
    }
}
