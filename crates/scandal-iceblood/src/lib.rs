//! Private query lowering and vector export for the Iceblood 0.4.2 host in scandal-c/iceblood.
//! local.c owns one builder per file. It lends pointers for the duration of each
//! call and transfers each scalar partial once. No additional ScanDAL API.
mod descriptor;
mod expr;
mod request;
mod schema;
mod vectors;
use expr::Filter;
use scandal_c::*;
use std::ptr::null_mut;
use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

#[derive(Default)]
enum Wanted {
    #[default]
    All,
    First(u64),
    Top(usize, bool, bool, u64),
}

#[derive(Default)]
struct Builder {
    names: Vec<String>,
    measures: Vec<i32>,
    rows_only: bool,
    projections: Vec<Vec<u8>>,
    filters: Vec<Filter>,
    selection: Option<Vec<scandal_range>>,
    wanted: Wanted,
    cutoff: Option<(usize, bool)>,
    bound: Option<Vec<u8>>,
    dtype: Option<DType>,
    dynamic: *mut scandal_dynamic,
    merger: *mut scandal_merger,
    results: Vec<Partial>,
}

#[derive(Clone, Default)]
struct Partial {
    sum: i128,
    count: u64,
    min: i64,
    max: i64,
}

impl Drop for Builder {
    fn drop(&mut self) {
        // SAFETY: both handles belong to this builder until consumed.
        unsafe {
            scandal_dynamic_free(self.dynamic);
            scandal_merger_free(self.merger);
        }
    }
}

fn run<T: Copy>(fallback: T, f: impl FnOnce() -> VortexResult<T>) -> T {
    let mut err = null_mut();
    // SAFETY: fresh, exclusive error slot for the duration of the call.
    let value = unsafe { call(&mut err, fallback, f) };
    if !err.is_null() {
        // SAFETY: the failed call transfers its error.
        eprintln!(
            "Iceblood request: {}",
            unsafe { take(err) }.to_string_lossy()
        );
    }
    value
}

#[unsafe(no_mangle)]
extern "C" fn ibq_new() -> *mut Builder {
    guard(|| owned(Builder::default()))
}
#[unsafe(no_mangle)]
unsafe extern "C" fn ibq_free(p: *mut Builder) {
    if !p.is_null() {
        // SAFETY: local.c transfers its sole handle.
        guard(|| drop(unsafe { take(p) }));
    }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn ibq_project(
    b: &mut Builder,
    p: *const u8,
    len: usize,
    expr: *const u8,
    n: usize,
) -> i32 {
    run(-1, || {
        // SAFETY: local.c lends the name bytes for this call.
        let name = std::str::from_utf8(unsafe { slice(p, len) }).map_err(|e| vortex_err!("{e}"))?;
        b.names.push(name.to_owned());
        b.measures.push(1);
        // SAFETY: the host lends the descriptor for this call.
        b.projections.push(unsafe { slice(expr, n) }.to_vec());
        Ok(0)
    })
}
#[unsafe(no_mangle)]
unsafe extern "C" fn ibq_filter(b: &mut Builder, p: *const u8, n: usize) -> i32 {
    // SAFETY: the host lends the descriptor for this call.
    b.filters
        .push(Filter::Expression(unsafe { slice(p, n) }.to_vec()));
    0
}
#[unsafe(no_mangle)]
unsafe extern "C" fn ibq_only(b: &mut Builder, rows: *const u64, n: usize) -> i32 {
    // SAFETY: local.c lends the positions for this call, including an empty selection.
    let rows = unsafe { slice(rows, n) };
    b.selection = Some(
        rows.iter()
            .filter_map(|&start| {
                Some(scandal_range {
                    start,
                    end: start.checked_add(1)?,
                })
            })
            .collect(),
    );
    0
}

#[unsafe(no_mangle)]
unsafe extern "C" fn ibq_member(b: &mut Builder, i: usize, p: *const u8, len: usize) -> i32 {
    // SAFETY: local.c lends the literal for this call.
    let value = unsafe { slice(p, len) }.to_vec();
    for filter in &mut b.filters {
        if let Filter::Members(index, values) = filter
            && *index == i
        {
            values.push(value);
            return 0;
        }
    }
    b.filters.push(Filter::Members(i, vec![value]));
    0
}

// The host accepts or declines all totals together. Check before offering them.
#[unsafe(no_mangle)]
extern "C" fn ibq_can_sum(b: &Builder, plan: &scandal_plan, rows_only: bool) -> bool {
    guard(|| b.can_sum(plan.plan.dtype(), rows_only))
}

impl Builder {
    fn can_sum(&self, schema: &DType, rows_only: bool) -> bool {
        if self.selection.is_some() || !matches!(self.wanted, Wanted::All) {
            return false;
        }
        if rows_only {
            return true;
        }
        if self.projections.iter().all(|wire| wire == b"skip") {
            return false;
        }
        self.values(schema).is_ok_and(|values| {
            values.iter().zip(&self.measures).all(|(value, flags)| {
                *flags == 0
                    || value.return_dtype(schema).is_ok_and(|t| {
                        t.is_signed_int()
                            || (flags & 1 == 0 && schema::temporal_scale(&t).is_some())
                    })
            })
        })
    }
}

#[unsafe(no_mangle)]
extern "C" fn ibq_measures(b: &mut Builder, i: usize, flags: i32) -> i32 {
    if flags & !7 != 0 || b.dtype.is_some() {
        return -1;
    }
    if let Some(slot) = b.measures.get_mut(i) {
        *slot = flags;
        0
    } else {
        -1
    }
}
#[unsafe(no_mangle)]
extern "C" fn ibq_nonempty(b: &mut Builder, i: usize) -> i32 {
    b.filters.push(Filter::Nonempty(i));
    0
}
#[unsafe(no_mangle)]
unsafe extern "C" fn ibq_contains(b: &mut Builder, i: usize, p: *const u8, len: usize) -> i32 {
    // SAFETY: local.c lends the literal bytes for this call.
    b.filters
        .push(Filter::Contains(i, unsafe { slice(p, len) }.to_vec()));
    0
}
#[unsafe(no_mangle)]
extern "C" fn ibq_range(b: &mut Builder, i: usize, lo: i64, hi: i64, exclude: i32, x: i64) -> i32 {
    b.filters
        .push(Filter::Range(i, lo, hi, (exclude != 0).then_some(x)));
    0
}
#[unsafe(no_mangle)]
extern "C" fn ibq_first(b: &mut Builder, limit: u64) -> i32 {
    if !matches!(b.wanted, Wanted::All) {
        return -1;
    }
    b.wanted = Wanted::First(limit);
    0
}

#[unsafe(no_mangle)]
extern "C" fn ibq_topn(b: &mut Builder, i: usize, desc: i32, nulls: i32, n: u64) -> i32 {
    if i >= b.names.len() || !matches!(b.wanted, Wanted::All) {
        return -1;
    }
    b.wanted = Wanted::Top(i, desc != 0, nulls != 0, n);
    0
}
#[unsafe(no_mangle)]
unsafe extern "C" fn ibq_text_bound(
    b: &mut Builder,
    i: usize,
    desc: i32,
    present: i32,
    p: *const u8,
    len: usize,
) -> i32 {
    run(-1, || {
        let descending = desc != 0;
        if let Some(old) = b.cutoff {
            vortex_ensure!(old == (i, descending), "changed order key");
        } else if matches!(b.wanted, Wanted::Top(key, desc, false, _) if key == i && desc == descending)
        {
            // This scan sees every candidate. Top-N already maintains the
            // inclusive cutoff, including when the host tightens its bound.
            return Ok(0);
        } else {
            vortex_ensure!(
                i < b.names.len() && b.dtype.is_none(),
                "invalid order registration"
            );
            b.cutoff = Some((i, descending));
            b.filters.push(Filter::Cutoff(i));
        }
        if present != 0 {
            // SAFETY: local.c lends the bound until return.
            let bytes = unsafe { slice(p, len) };
            if let Some(old) = &b.bound {
                vortex_ensure!(
                    if descending {
                        bytes >= old.as_slice()
                    } else {
                        bytes <= old.as_slice()
                    },
                    "bound widened"
                );
            }
            b.bound = Some(bytes.to_vec());
            b.publish()?;
        }
        Ok(0)
    })
}

#[unsafe(no_mangle)]
unsafe extern "C" fn ibq_start(
    b: &mut Builder,
    session: *const scandal_session,
    plan: &scandal_plan,
    config: &scandal_config,
    mode: i32,
    rows_only: bool,
) -> *mut scandal_scan {
    b.rows_only = rows_only;
    run(null_mut(), || b.start(session, plan, config, mode))
}
#[unsafe(no_mangle)]
unsafe extern "C" fn ibq_merge(b: &mut Builder, batch: *mut scandal_batch) -> i32 {
    run(-1, || {
        let mut err = null_mut();
        // SAFETY: the merger borrows this live partial before we release it.
        unsafe {
            scandal_merger_merge(b.merger, batch, &mut err);
            scandal_batch_free(batch);
        }
        request::check(err)?;
        Ok(0)
    })
}
#[unsafe(no_mangle)]
extern "C" fn ibq_finish(b: &mut Builder, whole: &mut u64) -> i32 {
    run(-1, || b.finish(whole).map(|()| 0))
}
#[unsafe(no_mangle)]
extern "C" fn ibq_total(
    b: &Builder,
    i: usize,
    hi: &mut i64,
    lo: &mut u64,
    count: &mut u64,
    min: &mut i64,
    max: &mut i64,
) -> i32 {
    let Some(result) = b.results.get(i) else {
        return -1;
    };
    *count = result.count;
    *min = result.min;
    *max = result.max;
    let bytes = result.sum.to_le_bytes();
    let (words, _) = bytes.as_chunks::<8>();
    *lo = u64::from_le_bytes(words[0]);
    *hi = i64::from_le_bytes(words[1]);
    0
}

#[cfg(test)]
mod tests {
    use super::{Builder, ibq_measures, ibq_text_bound, ibq_topn};
    use vortex_array::dtype::{DType, Nullability::NonNullable, PType};

    #[test]
    fn only_matching_nulls_last_top_n_owns_text_updates() {
        for (key, desc, nulls_first, shared) in [
            (0, 1, 0, true),
            (1, 1, 0, false),
            (0, 0, 0, false),
            (0, 1, 1, false),
        ] {
            let mut request = Builder::default();
            request.names.extend(["a".to_owned(), "b".to_owned()]);
            assert_eq!(ibq_topn(&mut request, key, desc, nulls_first, 10), 0);
            // SAFETY: both byte strings outlive their calls.
            unsafe {
                assert_eq!(ibq_text_bound(&mut request, 0, 1, 0, b"".as_ptr(), 0), 0);
                if shared {
                    // Once bound, the scan cannot register new filters.
                    request.dtype = Some(DType::struct_(
                        [("a", DType::Utf8(NonNullable))],
                        NonNullable,
                    ));
                }
                assert_eq!(ibq_text_bound(&mut request, 0, 1, 1, b"x".as_ptr(), 1), 0);
            }
            assert_eq!(request.filters.len(), usize::from(!shared));
            assert_eq!(request.cutoff, (!shared).then_some((0, true)));
            assert_eq!(request.bound, (!shared).then(|| b"x".to_vec()));
        }
    }

    #[test]
    fn unsigned_input_prevents_wide_totals_unless_only_counted() {
        let schema = DType::struct_(
            [
                ("a", DType::Primitive(PType::I32, NonNullable)),
                ("b", DType::Primitive(PType::U32, NonNullable)),
            ],
            NonNullable,
        );
        let mut request = Builder::default();
        request.names.extend(["a".to_owned(), "b".to_owned()]);
        request.projections.extend([vec![], vec![]]);
        request.measures.extend([1, 1]);
        assert!(!request.can_sum(&schema, false));
        assert_eq!(ibq_measures(&mut request, 1, 0), 0);
        assert!(request.can_sum(&schema, false));
    }
}
