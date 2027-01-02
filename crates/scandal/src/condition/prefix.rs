//! String bounds are bytewise. A suffix wildcard accepts the entire prefix interval.
use super::domain::{Domain, NULL, VALUE};
use super::truth::Truth;
use scandal_vortex_kernels::expr::Utf8PrefixInOptions;
use vortex_array::scalar::Scalar;

impl Domain {
    fn strings(&self, test: impl FnOnce(Option<&str>, Option<&str>) -> Truth) -> Truth {
        let mut result = if self.kinds & NULL != 0 {
            Truth::NULL
        } else {
            Truth::EMPTY
        };
        if self.kinds & VALUE != 0 {
            fn text(s: &Scalar) -> Option<&str> {
                Some(s.as_utf8_opt()?.value()?.as_str())
            }
            let lo = self.lo.as_ref().and_then(text);
            let hi = self.hi.as_ref().and_then(text);
            result = result.union(test(lo, hi));
        }
        result
    }

    pub(super) fn like(&self, pattern: &Scalar, insensitive: bool) -> Truth {
        let Some(pattern) = pattern.as_utf8_opt().and_then(|s| s.value()) else {
            return Truth::NULL;
        };
        let pattern = pattern.as_str();
        self.strings(|lo, hi| {
            if pattern == "%" {
                return Truth::YES;
            }
            if insensitive || pattern.contains('\\') {
                return Truth::BOTH;
            }
            let Some(at) = pattern.find(['%', '_']) else {
                return if lo.is_some_and(|lo| lo > pattern) || hi.is_some_and(|hi| hi < pattern) {
                    Truth::NO
                } else if lo == Some(pattern) && hi == Some(pattern) {
                    Truth::YES
                } else {
                    Truth::BOTH
                };
            };
            let prefix = &pattern[..at];
            if hi.is_some_and(|hi| hi < prefix)
                || lo.is_some_and(|lo| lo > prefix && !lo.starts_with(prefix))
            {
                return Truth::NO;
            }
            if pattern[at..].bytes().all(|b| b == b'%')
                && lo.is_some_and(|s| s.starts_with(prefix))
                && hi.is_some_and(|s| s.starts_with(prefix))
            {
                Truth::YES
            } else {
                Truth::BOTH
            }
        })
    }

    pub(super) fn contains_any(&self, matches_empty: bool) -> Truth {
        self.strings(|_, _| {
            if matches_empty {
                Truth::YES
            } else {
                Truth::BOTH
            }
        })
    }

    pub(super) fn prefixes(&self, options: &Utf8PrefixInOptions) -> Truth {
        self.strings(|lo, hi| {
            let Some(needles) = options.needles() else {
                return Truth::BOTH;
            };
            let mut result = Truth::NO;
            for (key, prefix) in needles {
                let matches = |s: &str| if prefix { s.starts_with(key) } else { s == key };
                if lo.is_some_and(matches) && hi.is_some_and(matches) {
                    return Truth::YES;
                }
                if !lo.is_some_and(|s| s > key && !matches(s)) && !hi.is_some_and(|s| s < key) {
                    result = Truth::BOTH;
                }
            }
            result
        })
    }
}
