// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Pure synchronous zero-I/O compressed-domain string filter kernels for `VarBinViewArray`.
//!
//! Exploits `BinaryView`'s 4-byte inline prefix and inline `<= 12`-byte representation to reject
//! non-matching rows without dereferencing out-of-line string buffers.

use memchr::memmem;
use vortex_array::arrays::VarBinViewArray;
use vortex_array::ExecutionCtx;
use vortex_buffer::BitBufferMut;
use vortex_error::VortexResult;
use vortex_mask::Mask;

/// A simple `LIKE` pattern that can be evaluated without regex compilation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SimpleLikePattern<'a> {
    /// Matches every non-null row (`%`).
    MatchAll,
    /// Exact equality (`literal`, no wildcards).
    Eq(&'a [u8]),
    /// Prefix match (`prefix%`).
    StartsWith(&'a [u8]),
    /// Substring match (`%substr%`).
    Contains(&'a [u8]),
}

/// Parses a case-sensitive `LIKE` pattern without `_` or `\` escapes into a [`SimpleLikePattern`].
#[must_use]
pub fn parse_simple_like_pattern(pattern: &str, case_insensitive: bool) -> Option<SimpleLikePattern<'_>> {
    if case_insensitive || pattern.contains('_') || pattern.contains('\\') {
        return None;
    }
    if pattern == "%" {
        return Some(SimpleLikePattern::MatchAll);
    }
    if !pattern.contains('%') {
        return Some(SimpleLikePattern::Eq(pattern.as_bytes()));
    }
    if let Some(prefix) = pattern.strip_suffix('%')
        && !prefix.contains('%')
    {
        return Some(SimpleLikePattern::StartsWith(prefix.as_bytes()));
    }
    if let Some(inner) = pattern.strip_prefix('%').and_then(|s| s.strip_suffix('%'))
        && !inner.contains('%')
    {
        return Some(SimpleLikePattern::Contains(inner.as_bytes()));
    }
    None
}

/// Evaluates `array == needle` on a [`VarBinViewArray`], returning a [`Mask`] where nulls are `false`.
pub fn filter_varbinview_eq(
    array: &VarBinViewArray,
    needle: &[u8],
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<Mask> {
    let len = array.len();
    if len == 0 {
        return Ok(Mask::new_false(0));
    }
    let validity = array.validity()?.execute_mask(len, exec_ctx)?;
    if matches!(validity, Mask::AllFalse(_)) {
        return Ok(Mask::new_false(len));
    }
    let all_valid = validity.all_true();
    let views = array.views();
    let mut out = BitBufferMut::new_unset(len);

    if needle.len() <= 12 {
        for (i, view) in views.iter().enumerate() {
            if !all_valid && !validity.value(i) {
                continue;
            }
            if view.is_inlined() && view.as_inlined().value() == needle {
                out.set(i);
            }
        }
    } else {
        let needle_prefix: [u8; 4] = [needle[0], needle[1], needle[2], needle[3]];
        for (i, view) in views.iter().enumerate() {
            if !all_valid && !validity.value(i) {
                continue;
            }
            if view.is_inlined() || view.len() as usize != needle.len() {
                continue;
            }
            if view.as_view().prefix != needle_prefix {
                continue;
            }
            if array.bytes_at(i).as_ref() == needle {
                out.set(i);
            }
        }
    }

    Ok(Mask::from_buffer(out.freeze()))
}

/// Evaluates `array.starts_with(prefix)` on a [`VarBinViewArray`], returning a [`Mask`] where nulls are `false`.
pub fn filter_varbinview_starts_with(
    array: &VarBinViewArray,
    prefix: &[u8],
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<Mask> {
    let len = array.len();
    if len == 0 {
        return Ok(Mask::new_false(0));
    }
    let validity = array.validity()?.execute_mask(len, exec_ctx)?;
    if matches!(validity, Mask::AllFalse(_)) {
        return Ok(Mask::new_false(len));
    }
    if prefix.is_empty() {
        return Ok(validity);
    }

    let all_valid = validity.all_true();
    let views = array.views();
    let mut out = BitBufferMut::new_unset(len);

    if prefix.len() <= 4 {
        let plen = prefix.len();
        for (i, view) in views.iter().enumerate() {
            if !all_valid && !validity.value(i) {
                continue;
            }
            if (view.len() as usize) < plen {
                continue;
            }
            let view_prefix = if view.is_inlined() {
                &view.as_inlined().value()[..plen]
            } else {
                &view.as_view().prefix[..plen]
            };
            if view_prefix == prefix {
                out.set(i);
            }
        }
    } else {
        let prefix4: [u8; 4] = [prefix[0], prefix[1], prefix[2], prefix[3]];
        for (i, view) in views.iter().enumerate() {
            if !all_valid && !validity.value(i) {
                continue;
            }
            if (view.len() as usize) < prefix.len() {
                continue;
            }
            if view.is_inlined() {
                if view.as_inlined().value().starts_with(prefix) {
                    out.set(i);
                }
            } else if view.as_view().prefix == prefix4 && array.bytes_at(i).as_ref().starts_with(prefix) {
                out.set(i);
            }
        }
    }

    Ok(Mask::from_buffer(out.freeze()))
}

/// Evaluates `array.contains(substr)` on a [`VarBinViewArray`] using `memchr::memmem`,
/// returning a [`Mask`] where nulls are `false`.
pub fn filter_varbinview_contains(
    array: &VarBinViewArray,
    substr: &[u8],
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<Mask> {
    let len = array.len();
    if len == 0 {
        return Ok(Mask::new_false(0));
    }
    let validity = array.validity()?.execute_mask(len, exec_ctx)?;
    if matches!(validity, Mask::AllFalse(_)) {
        return Ok(Mask::new_false(len));
    }
    if substr.is_empty() {
        return Ok(validity);
    }

    let all_valid = validity.all_true();
    let views = array.views();
    let finder = memmem::Finder::new(substr);
    let mut out = BitBufferMut::new_unset(len);

    for (i, view) in views.iter().enumerate() {
        if !all_valid && !validity.value(i) {
            continue;
        }
        if (view.len() as usize) < substr.len() {
            continue;
        }
        let haystack: &[u8] = if view.is_inlined() {
            view.as_inlined().value()
        } else {
            array.bytes_at(i).as_ref()
        };
        if finder.find(haystack).is_some() {
            out.set(i);
        }
    }

    Ok(Mask::from_buffer(out.freeze()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use vortex_array::LEGACY_SESSION;
    use vortex_array::VortexSessionExecute;

    #[test]
    fn simple_like_pattern_parsing() {
        assert_eq!(
            parse_simple_like_pattern("%", false),
            Some(SimpleLikePattern::MatchAll)
        );
        assert_eq!(
            parse_simple_like_pattern("hello", false),
            Some(SimpleLikePattern::Eq(b"hello"))
        );
        assert_eq!(
            parse_simple_like_pattern("pre%", false),
            Some(SimpleLikePattern::StartsWith(b"pre"))
        );
        assert_eq!(
            parse_simple_like_pattern("%mid%", false),
            Some(SimpleLikePattern::Contains(b"mid"))
        );
        assert_eq!(parse_simple_like_pattern("a_b", false), None);
        assert_eq!(parse_simple_like_pattern("a%b", false), None);
        assert_eq!(parse_simple_like_pattern("pre%", true), None);
    }

    #[test]
    fn varbinview_eq_starts_with_contains_differential() {
        let mut ctx = LEGACY_SESSION.create_execution_ctx();
        let values: Vec<Option<&str>> = vec![
            Some("abc"),
            Some("abcdef"),
            Some("abcd_long_out_of_line_string_1"),
            Some("abcd_long_out_of_line_string_2"),
            None,
            Some("xyz_long_out_of_line_string_needle"),
            Some(""),
        ];
        let arr = VarBinViewArray::from_iter_nullable_str(values.iter().copied());

        let eq_short = filter_varbinview_eq(&arr, b"abc", &mut ctx).unwrap();
        assert_eq!(
            (0..arr.len()).map(|i| eq_short.value(i)).collect::<Vec<_>>(),
            vec![true, false, false, false, false, false, false]
        );

        let eq_long =
            filter_varbinview_eq(&arr, b"abcd_long_out_of_line_string_2", &mut ctx).unwrap();
        assert_eq!(
            (0..arr.len()).map(|i| eq_long.value(i)).collect::<Vec<_>>(),
            vec![false, false, false, true, false, false, false]
        );

        let sw4 = filter_varbinview_starts_with(&arr, b"abcd", &mut ctx).unwrap();
        assert_eq!(
            (0..arr.len()).map(|i| sw4.value(i)).collect::<Vec<_>>(),
            vec![false, true, true, true, false, false, false]
        );

        let sw_long =
            filter_varbinview_starts_with(&arr, b"abcd_long_out_of_line", &mut ctx).unwrap();
        assert_eq!(
            (0..arr.len()).map(|i| sw_long.value(i)).collect::<Vec<_>>(),
            vec![false, false, true, true, false, false, false]
        );

        let contains = filter_varbinview_contains(&arr, b"needle", &mut ctx).unwrap();
        assert_eq!(
            (0..arr.len()).map(|i| contains.value(i)).collect::<Vec<_>>(),
            vec![false, false, false, false, false, true, false]
        );
    }
}
