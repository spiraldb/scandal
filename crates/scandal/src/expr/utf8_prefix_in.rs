//! Single-pass native Vortex `ScalarFnVTable` for `SUBSTRING(col, 1, k) IN (...)` prefix matching,
//! with inline `BinaryView::prefix()` fast path for `k <= 4` ASCII prefixes.

use std::fmt;
use std::sync::Arc;

use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::varbinview::BinaryView;
use vortex_array::arrays::{BoolArray, Constant, ConstantArray, Dict, DictArray, VarBinViewArray};
use vortex_array::dtype::{DType, Nullability};
use vortex_array::kernel::SupportsFn;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::{Arity, ChildName, ExecutionArgs, ScalarFnId, ScalarFnVTable};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::BitBufferMut;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure};
use vortex_session::VortexSession;
use vortex_session::registry::CachedId;

/// Computes the smallest valid UTF-8 string strictly greater than every string starting with
/// `prefix`, or `None` if `prefix` consists solely of `'\u{10FFFF}'` characters (unbounded above).
#[must_use]
pub fn next_utf8_prefix(prefix: &str) -> Option<String> {
    let mut chars: Vec<char> = prefix.chars().collect();
    while let Some(ch) = chars.pop() {
        let code = ch as u32;
        let next = if code == 0xD7FF {
            // Skip UTF-16 surrogate range 0xD800..=0xDFFF; 0xE000 is the next valid char.
            char::from_u32(0xE000)
        } else if code < 0x10_FFFF {
            char::from_u32(code + 1)
        } else {
            None
        };
        if let Some(next_ch) = next {
            chars.push(next_ch);
            return Some(chars.into_iter().collect());
        }
    }
    None
}

/// Options for [`Utf8PrefixIn`]: matches strings whose first `prefix_len` Unicode scalar values
/// equal any entry in `prefixes`, or (when shorter than `prefix_len` chars) equal any entry in
/// `exact_eqs`.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Utf8PrefixInOptions {
    prefix_len: usize,
    prefixes: Arc<[Box<str>]>,
    exact_eqs: Arc<[Box<str>]>,
    all_ascii: bool,
    /// Pre-packed inline `u32` prefixes for `all_ascii && prefix_len <= 4` (`BinaryView::prefix()`).
    inline_prefixes: Arc<[u32]>,
    inline_mask: u32,
    // Inclusive lower bound and greatest needle, with its suffix rule.
    envelope: Option<(Box<str>, Box<str>, bool)>,
}

impl Utf8PrefixInOptions {
    /// Builds [`Utf8PrefixInOptions`] for `SUBSTRING(col, 1, prefix_len) IN (...)`.
    #[must_use]
    pub fn new(prefix_len: usize, prefixes: &[&str], exact_eqs: &[&str]) -> Self {
        let all_ascii =
            prefixes.iter().all(|s| s.is_ascii()) && exact_eqs.iter().all(|s| s.is_ascii());
        let (inline_prefixes, inline_mask) = if all_ascii && prefix_len <= 4 {
            let mask = match prefix_len {
                0 => 0,
                1 => 0x0000_00FF_u32,
                2 => 0x0000_FFFF_u32,
                3 => 0x00FF_FFFF_u32,
                _ => 0xFFFF_FFFF_u32,
            };
            let packed: Vec<u32> = prefixes
                .iter()
                .map(|s| u32::from_le_bytes(BinaryView::prefix_of(s.as_bytes())) & mask)
                .collect();
            (Arc::from(packed), mask)
        } else {
            (Arc::from([]), 0)
        };
        Self {
            prefix_len,
            prefixes: prefixes.iter().map(|&s| Box::from(s)).collect(),
            exact_eqs: exact_eqs.iter().map(|&s| Box::from(s)).collect(),
            all_ascii,
            inline_prefixes,
            inline_mask,
            envelope: if prefixes.iter().all(|p| p.chars().count() == prefix_len)
                && exact_eqs.iter().all(|s| s.chars().count() < prefix_len)
            {
                let needles = prefixes
                    .iter()
                    .map(|p| (*p, true))
                    .chain(exact_eqs.iter().map(|s| (*s, false)));
                needles
                    .clone()
                    .min()
                    .zip(needles.max())
                    .map(|((lo, _), (hi, open))| (lo.into(), hi.into(), open))
            } else {
                None
            },
        }
    }

    /// Returns `true` when neither `prefixes` nor `exact_eqs` contains any needle.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.prefixes.is_empty() && self.exact_eqs.is_empty()
    }

    /// A prefix includes all its extensions. Missing or malformed needles
    /// provide no bounds for a proof.
    pub(crate) fn bounding_envelope(&self) -> Option<(&str, &str, bool)> {
        self.envelope
            .as_ref()
            .map(|(lo, hi, open)| (lo.as_ref(), hi.as_ref(), *open))
    }

    #[inline]
    fn matches_str(&self, s: &str) -> bool {
        if self.all_ascii {
            return self.matches_ascii_bytes(s.as_bytes());
        }
        let mut char_end = s.len();
        let mut count = 0usize;
        for (idx, _) in s.char_indices() {
            if count == self.prefix_len {
                char_end = idx;
                break;
            }
            count += 1;
        }
        if count == self.prefix_len {
            let pref = &s[..char_end];
            self.prefixes.iter().any(|p| p.as_ref() == pref)
        } else {
            self.exact_eqs.iter().any(|e| e.as_ref() == s)
        }
    }

    #[inline]
    fn matches_ascii_bytes(&self, bytes: &[u8]) -> bool {
        if bytes.len() >= self.prefix_len {
            let head = &bytes[..self.prefix_len];
            self.prefixes.iter().any(|p| p.as_bytes() == head)
        } else {
            self.exact_eqs.iter().any(|e| e.as_bytes() == bytes)
        }
    }
}

impl fmt::Display for Utf8PrefixInOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "utf8_prefix_in(len={}, prefixes={}, exact={})",
            self.prefix_len,
            self.prefixes.len(),
            self.exact_eqs.len()
        )
    }
}

/// Native single-pass Vortex `ScalarFnVTable` evaluating `SUBSTRING(col, 1, k) IN (...)`
/// directly over `Constant`, `Dict` (once per unique dictionary entry!), and `VarBinViewArray`
/// (using inline `BinaryView::prefix()` for `k <= 4` ASCII prefixes with zero buffer indirection).
#[derive(Clone, Debug)]
pub struct Utf8PrefixIn;

impl ScalarFnVTable for Utf8PrefixIn {
    type Options = Utf8PrefixInOptions;

    fn id(&self) -> ScalarFnId {
        static ID: CachedId = CachedId::new("scandal.utf8_prefix_in");
        *ID
    }

    fn serialize(&self, _options: &Self::Options) -> VortexResult<Option<Vec<u8>>> {
        Ok(None)
    }

    fn deserialize(
        &self,
        _metadata: &[u8],
        _session: &VortexSession,
    ) -> VortexResult<Self::Options> {
        vortex_bail!("Utf8PrefixIn is an in-memory host function")
    }

    fn arity(&self, _options: &Self::Options) -> Arity {
        Arity::Exact(1)
    }

    fn child_name(&self, _options: &Self::Options, _child_idx: usize) -> ChildName {
        ChildName::from("input")
    }

    fn is_strict(&self, _options: &Self::Options) -> bool {
        true
    }

    fn is_infallible(&self, _options: &Self::Options) -> bool {
        true
    }

    fn return_dtype(&self, _options: &Self::Options, arg_dtypes: &[DType]) -> VortexResult<DType> {
        vortex_ensure!(
            arg_dtypes.len() == 1,
            "Utf8PrefixIn requires 1 argument, got {}",
            arg_dtypes.len()
        );
        match &arg_dtypes[0] {
            DType::Utf8(nullability) => Ok(DType::Bool(*nullability)),
            other => vortex_bail!("Utf8PrefixIn requires Utf8 input, got {other}"),
        }
    }

    fn supports(
        &self,
        _supports: SupportsFn<'_>,
        _options: &Self::Options,
        args: &[DType],
    ) -> bool {
        matches!(args, [DType::Utf8(_)])
    }

    fn execute(
        &self,
        options: &Self::Options,
        args: &dyn ExecutionArgs,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let input = args.get(0)?;
        execute_utf8_prefix_in(options, input, ctx)
    }
}

fn execute_utf8_prefix_in(
    opts: &Utf8PrefixInOptions,
    input: ArrayRef,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let len = input.len();
    let nullability = match input.dtype() {
        DType::Utf8(n) => *n,
        other => vortex_bail!("Utf8PrefixIn requires Utf8 input, got {other}"),
    };

    if let Some(c) = input.as_opt::<Constant>() {
        let scalar = match c.scalar().as_utf8().value() {
            Some(s) => Scalar::bool(opts.matches_str(s.as_str()), nullability),
            None => Scalar::null(DType::Bool(Nullability::Nullable)),
        };
        return Ok(ConstantArray::new(scalar, len).into_array());
    }

    if let Some(dict) = input.as_opt::<Dict>() {
        let eval_values = execute_utf8_prefix_in(opts, dict.values().clone(), ctx)?;
        return Ok(DictArray::try_new(dict.codes().clone(), eval_values)?.into_array());
    }

    let vbv = input.execute::<VarBinViewArray>(ctx)?;
    let validity = vbv.validity()?;
    let resolved = vbv.resolved_views();
    let mut bits = BitBufferMut::with_capacity_in(len, ctx.allocator().clone());

    if opts.all_ascii && opts.prefix_len <= 4 {
        let views = resolved.views();
        let packed = opts.inline_prefixes.as_ref();
        let mask = opts.inline_mask;
        let k = opts.prefix_len;
        if opts.exact_eqs.is_empty() {
            for view in views {
                let matched = (view.len() as usize) >= k && {
                    let head = u32::from_le_bytes(view.prefix()) & mask;
                    packed.contains(&head)
                };
                bits.append(matched);
            }
        } else {
            let exacts = opts.exact_eqs.as_ref();
            for view in views {
                let vlen = view.len() as usize;
                let matched = if vlen >= k {
                    let head = u32::from_le_bytes(view.prefix()) & mask;
                    packed.contains(&head)
                } else {
                    let pref = view.prefix();
                    exacts.iter().any(|e| e.as_bytes() == &pref[..vlen])
                };
                bits.append(matched);
            }
        }
    } else if opts.all_ascii {
        for row in 0..len {
            bits.append(opts.matches_ascii_bytes(resolved.bytes(row)));
        }
    } else {
        for row in 0..len {
            let matched =
                std::str::from_utf8(resolved.bytes(row)).is_ok_and(|s| opts.matches_str(s));
            bits.append(matched);
        }
    }

    Ok(BoolArray::new(bits.freeze(), validity).into_array())
}
