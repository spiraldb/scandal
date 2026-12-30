#![cfg_attr(
    test,
    allow(
        clippy::clone_on_ref_ptr,
        clippy::panic,
        clippy::unwrap_used,
        reason = "Test fixtures fail on unexpected results."
    )
)]
//! Single-owner, host-polled Parquet scan. See scandal.h for the ABI contract.
mod contains;
mod export;
mod range;
mod session;
mod totals;
use contains::Literal;
use export::Values;
use scandal::fields::Path;
use scandal::plan::{FieldOrdinal, FloatOrder, Plan};
use scandal::scan::{Memory, OrderKey, Progress, Query, Read, Scan, TopN, Wanted, Worker};
use scandal::seam::Load;
use session::{Clock, Session};
use std::ffi::{CString, c_char};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use vortex_array::VortexSessionExecute;
use vortex_array::memory::MemorySessionExt;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_expr::{and_collect, col};
use vortex_session::VortexSession;

enum State {
    Opening(Box<Load<Arc<Plan>>>),
    Offering(Box<totals::Offer>),
    Running(Scan, Worker, Option<u64>),
    Done,
}

#[repr(C)]
#[derive(Default, Clone, Copy)]
pub struct Stats {
    reads: u64,
    bytes: u64,
    batches: u64,
    rows: u64,
}

enum Request {
    All,
    Totals,
    TopN {
        index: usize,
        descending: bool,
        nulls_first: bool,
        want: u64,
    },
}

pub struct Handle {
    session: VortexSession,
    clock: Option<Clock>,
    bank: Arc<Memory>,
    names: Vec<String>,
    dictionaries: bool,
    request: Request,
    count_only: Vec<bool>,
    sums: Vec<i128>,
    ranges: Vec<(usize, range::Range)>,
    literals: Vec<(usize, Literal)>,
    state: State,
    pending: Option<Read>,
    batch: Vec<Values>,
    stats: Stats,
    error: Option<CString>,
}

#[repr(C)]
#[derive(Default)]
pub struct Event {
    offset: u64,
    length: u64,
}

#[repr(C)]
#[derive(Default)]
pub struct Column {
    kind: u32,
    values: *const u8,
    offsets: *const i32,
    bytes: u64,
}

impl Handle {
    fn call(&mut self, f: impl FnOnce(&mut Self) -> VortexResult<i32>) -> i32 {
        if self.error.is_some() {
            return -1;
        }
        let message = match catch_unwind(AssertUnwindSafe(|| f(self))) {
            Ok(Ok(status)) => return status,
            Ok(Err(e)) => e.to_string(),
            Err(_) => "ScanDAL panic".into(),
        };
        self.error = Some(CString::new(message.replace('\0', "?")).unwrap_or_default());
        self.state = State::Done;
        self.pending = None;
        -1
    }

    fn wanted(request: &Request, names: &[String], plan: &Plan) -> VortexResult<Wanted> {
        let Request::TopN {
            index,
            descending,
            nulls_first,
            want,
        } = *request
        else {
            return Ok(Wanted::All);
        };
        let key = OrderKey {
            expr: col(names[index].clone()).bind(plan.dtype())?,
            descending,
            nulls_first,
        };
        if !key.expr.dtype().is_signed_int() || !key.supported() {
            return Ok(Wanted::All);
        }
        Ok(Wanted::TopN(TopN {
            keys: vec![key],
            float_order: FloatOrder::TotalOrder,
            limit: want,
            offset: 0,
            complete: false,
        }))
    }

    fn step(&mut self, now: u64, event: &mut Event) -> VortexResult<i32> {
        if self.pending.is_some() || !self.batch.is_empty() || !self.sums.is_empty() {
            vortex_bail!("complete read or release batch before stepping")
        }
        let clock = || self.clock.map_or(now, |clock| clock());
        let read = match &mut self.state {
            State::Opening(load) => {
                if let Some(plan) = load.step()? {
                    if self.names.is_empty() {
                        vortex_bail!("empty projection")
                    }
                    let fields = plan.dtype().as_struct_fields();
                    let mut filters = Vec::new();
                    let paths = self
                        .names
                        .iter()
                        .enumerate()
                        .map(|(index, name)| {
                            let names = fields.names();
                            let mut matches = names
                                .iter()
                                .enumerate()
                                .filter(|(_, n)| n.as_ref() == name.as_str());
                            let (i, _) = matches
                                .next()
                                .ok_or_else(|| vortex_err!("unknown field {name}"))?;
                            if matches.next().is_some() {
                                vortex_bail!("ambiguous field {name}")
                            }
                            let dtype = fields
                                .field_by_index(i)
                                .ok_or_else(|| vortex_err!("missing column"))?;

                            for (_, range) in self.ranges.iter().filter(|(c, _)| *c == index) {
                                filters.push(range.predicate(name, &dtype)?);
                            }
                            for (_, literal) in self.literals.iter().filter(|(c, _)| *c == index) {
                                filters.push(literal.predicate(name, &dtype));
                            }
                            Ok(FieldOrdinal(i))
                        })
                        .collect::<VortexResult<Vec<_>>>()?;
                    let query = Query {
                        rows: None,
                        filter: and_collect(filters)
                            .map(|expr| expr.bind(plan.dtype()))
                            .transpose()?,
                        emit: Path::project(
                            plan.dtype(),
                            paths.iter().copied().map(Path::from).collect(),
                        )?,
                        ordered: false,
                        wanted: Self::wanted(&self.request, &self.names, &plan)?,
                    };
                    let plan = Arc::clone(plan.as_ref());
                    if query.filter.is_none()
                        && matches!(self.request, Request::Totals)
                        && plan.rows() > 0
                        && let Some(aggregate) = totals::aggregate(&plan, &paths, &self.count_only)
                    {
                        event.length = plan.rows();
                        self.state = State::Offering(Box::new(totals::Offer {
                            plan,
                            query,
                            aggregate,
                        }));
                        return Ok(4);
                    }
                    self.start(plan, query, None)?;
                    return Ok(1);
                }
                load.next_read()
            }
            State::Offering(_) => vortex_bail!("answer totals offer before stepping"),
            State::Running(scan, worker, remaining) => match worker.step(clock)? {
                Progress::Done => {
                    if remaining.is_some_and(|n| n != 0) {
                        vortex_bail!("incomplete aggregate")
                    }
                    self.state = State::Done;
                    return Ok(0);
                }
                Progress::Output(b) => {
                    if let Some(left) = remaining {
                        event.length = totals::partial(
                            b.array,
                            &mut self.session.create_execution_ctx(),
                            left,
                            &mut self.sums,
                            &self.count_only,
                        )?;
                        return Ok(if event.length == 0 { 1 } else { 5 });
                    }
                    let len = b.array.len();
                    self.batch = export::batch(
                        b.array,
                        self.names.len(),
                        self.dictionaries,
                        &mut self.session.create_execution_ctx(),
                    )?;
                    event.length = len as u64;
                    self.stats.batches += 1;
                    self.stats.rows += event.length;
                    return Ok(3);
                }
                Progress::Continue | Progress::Idle => scan.next_read(clock()),
            },
            State::Done => return Ok(0),
        };
        if let Some(read) = read {
            event.offset = read.span().offset;
            event.length = u64::from(read.span().len);
            self.pending = Some(read);
            return Ok(2);
        }
        Ok(1)
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn scandal_open(size: u64) -> *mut Handle {
    catch_unwind(|| Handle::open(&Session::new(usize::MAX), size)).unwrap_or_default()
}

impl Handle {
    fn open(s: &Session, size: u64) -> *mut Handle {
        let session = s.session.clone();
        let root = scandal_parquet::open(0, size, &session);
        let load = Load::with_bank(&root, &session, &[], Arc::clone(&s.bank), || {});
        Box::into_raw(Box::new(Handle {
            session,
            bank: Arc::clone(&s.bank),
            clock: s.clock,
            names: vec![],
            dictionaries: false,
            request: Request::All,
            count_only: vec![],
            sums: vec![],
            ranges: vec![],
            literals: vec![],
            state: State::Opening(Box::new(load)),
            pending: None,
            batch: vec![],
            stats: Stats::default(),
            error: None,
        }))
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn scandal_request_topn(
    h: &mut Handle,
    index: usize,
    descending: i32,
    nulls_first: i32,
    want: u64,
) -> i32 {
    h.call(|h| {
        if !matches!(h.state, State::Opening(_))
            || !matches!(h.request, Request::All)
            || index >= h.names.len()
        {
            vortex_bail!("invalid TopN request")
        }
        if want == 0 {
            return Ok(0);
        }
        h.request = Request::TopN {
            index,
            descending: descending != 0,
            nulls_first: nulls_first != 0,
            want,
        };
        Ok(1)
    })
}

/// # Safety
/// The name points to len readable bytes for the duration of this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_project(h: &mut Handle, name: *const u8, len: usize) -> i32 {
    h.call(|h| {
        if !matches!(h.state, State::Opening(_)) || name.is_null() || len > isize::MAX as usize {
            vortex_bail!("invalid projection")
        }
        // SAFETY: borrowed input as specified by the caller.
        let bytes = unsafe { std::slice::from_raw_parts(name, len) };
        h.count_only.push(false);
        h.names.push(
            std::str::from_utf8(bytes)
                .map_err(|_| vortex_err!("invalid UTF-8 name"))?
                .to_owned(),
        );
        Ok(0)
    })
}
/// # Safety
/// Output must point to writable, aligned, non-overlapping storage.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_step(h: &mut Handle, now: u64, event: *mut Event) -> i32 {
    let mut e = Event::default();
    let status = h.call(|h| h.step(now, &mut e));
    // SAFETY: caller supplies writable storage.
    unsafe { event.write(e) };
    status
}
/// # Safety
/// Data is null on failure or points to len readable bytes until return.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_complete(
    h: &mut Handle,
    now: u64,
    data: *const u8,
    len: usize,
) -> i32 {
    h.call(|h| {
        let read = h
            .pending
            .take()
            .ok_or_else(|| vortex_err!("no pending read"))?;
        if data.is_null() || len > isize::MAX as usize || len != read.span().len as usize {
            vortex_bail!("failed or short read at {}", read.span().offset)
        }
        // SAFETY: the host retains the buffer until this copy completes.
        let bytes = unsafe { std::slice::from_raw_parts(data, len) };
        read.complete(
            now,
            Ok(ByteBuffer::copy_from_in(bytes, h.session.allocator())),
        );
        h.stats.reads += 1;
        h.stats.bytes += len as u64;
        Ok(0)
    })
}
/// # Safety
/// Output must point to writable, aligned, non-overlapping storage.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_column(h: &mut Handle, i: usize, out: *mut Column) -> i32 {
    h.call(|h| {
        let a = h
            .batch
            .get(i)
            .ok_or_else(|| vortex_err!("invalid batch column"))?;
        let view = match a {
            Values::Bytes(data, offsets) | Values::Dictionary(data, offsets, _) => Column {
                kind: if matches!(a, Values::Dictionary(..)) {
                    3
                } else {
                    2
                },
                values: data.as_ptr(),
                offsets: offsets.as_ptr(),
                bytes: data.len() as u64,
            },
            Values::Int(data) => Column {
                kind: 1,
                values: data.as_ptr().cast(),
                offsets: std::ptr::null(),
                bytes: data.len() as u64 * 8,
            },
        };
        // SAFETY: caller supplies writable storage.
        unsafe { out.write(view) };
        Ok(0)
    })
}
#[unsafe(no_mangle)]
pub extern "C" fn scandal_release(h: &mut Handle) {
    h.sums.clear();
    h.batch.clear()
}
#[unsafe(no_mangle)]
pub extern "C" fn scandal_cancel(h: &mut Handle) {
    h.call(|h| {
        if let State::Running(scan, ..) = &h.state {
            scan.cancel(vortex_err!("cancelled"))
        }
        vortex_bail!("cancelled")
    });
}
/// # Safety
/// Output must point to writable, aligned, non-overlapping storage.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_stats(h: &Handle, out: *mut Stats) {
    // SAFETY: caller supplies writable storage.
    unsafe { out.write(h.stats) }
}
#[unsafe(no_mangle)]
pub extern "C" fn scandal_error(h: &Handle) -> *const c_char {
    h.error.as_ref().map_or(std::ptr::null(), |e| e.as_ptr())
}
/// # Safety
/// Pass null or the unique live pointer returned by scandal_open exactly once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_close(h: *mut Handle) {
    if !h.is_null() {
        // SAFETY: ownership returns from the caller here.
        drop(unsafe { Box::from_raw(h) });
    }
}

/// # Safety
/// The literal points to len readable bytes until return.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_contains(
    h: &mut Handle,
    i: usize,
    data: *const u8,
    len: usize,
) -> i32 {
    h.call(|h| {
        if !matches!(h.state, State::Opening(_))
            || i >= h.names.len()
            || data.is_null()
            || len == 0
            || len > isize::MAX as usize
        {
            vortex_bail!("invalid substring condition")
        }
        // SAFETY: the caller supplies a readable literal until the copy finishes.
        let bytes = unsafe { std::slice::from_raw_parts(data, len) };
        h.literals.push((i, Literal(bytes.to_vec())));
        Ok(0)
    })
}

#[cfg(test)]
mod tests;
