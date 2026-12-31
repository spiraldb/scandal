//! A continuation lives only in the lookup. Returning a matching load consumes it once.
use std::mem;
use std::ptr::null_mut;
use std::sync::Arc;

use scandal::lookup::{Entry, Lookup, Value};
use scandal::plan::Object;
use scandal::scan::LinkEstimate;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure};
use vortex_session::VortexSession;

use super::{Answer, scandal_table};
use crate::ffi::*;

pub struct scandal_lookup {
    session: VortexSession,
    state: State,
}

type Resume = Box<dyn FnOnce(Arc<Value>) -> VortexResult<Lookup<Answer>> + Send>;

enum State {
    Asking(Lookup<Answer>),
    Loading(Arc<()>, Resume),
    Failed,
}

impl scandal_lookup {
    pub(super) fn new(session: &VortexSession, question: Lookup<Answer>) -> Self {
        Self {
            session: session.clone(),
            state: State::Asking(question),
        }
    }

    fn take(&mut self) -> State {
        mem::replace(&mut self.state, State::Failed)
    }

    fn paths(&self) -> &[String] {
        match &self.state {
            State::Asking(Lookup::List(path, _) | Lookup::Whole(path, ..)) => {
                std::slice::from_ref(path)
            }
            State::Asking(Lookup::Sizes(paths, _) | Lookup::Read(paths, ..)) => paths,
            _ => &[],
        }
    }

    fn immutable(&self) -> bool {
        matches!(self.state, State::Asking(Lookup::Read(_, _, _, true)))
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_lookup_question(lookup: *mut scandal_lookup) -> scandal_question {
    // SAFETY: The host lends a live lookup exclusively.
    unsafe {
        guard(|| match &get(lookup).state {
            State::Asking(Lookup::List(..)) => SCANDAL_LIST,
            State::Asking(Lookup::Sizes(..)) => SCANDAL_SIZES,
            State::Asking(Lookup::Whole(..)) => SCANDAL_WHOLE,
            State::Asking(Lookup::Read(..)) => SCANDAL_READ,
            _ => SCANDAL_READY,
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_lookup_paths_len(lookup: *mut scandal_lookup) -> usize {
    // SAFETY: The host lends a live lookup exclusively.
    unsafe { guard(|| get(lookup).paths().len()) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_lookup_path(
    lookup: *mut scandal_lookup,
    i: usize,
) -> scandal_bytes {
    // SAFETY: The host uses the path only while this question remains current.
    unsafe { guard(|| get(lookup).paths()[i].as_str().into()) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_lookup_immutable(lookup: *mut scandal_lookup) -> bool {
    // SAFETY: The host lends a live lookup exclusively.
    unsafe { guard(|| get(lookup).immutable()) }
}

impl scandal_entry {
    unsafe fn decode(&self) -> VortexResult<Entry> {
        // SAFETY: The host lends both fields for this call. The entry owns copies.
        unsafe {
            Ok(Entry {
                path: self.path.text()?.to_owned(),
                size: (self.size_known != 0).then_some(self.size),
                modified_ms: (self.modified_known != 0).then_some(self.modified_ms),
                revision: (self.revision.len != 0).then(|| self.revision.as_slice().to_vec()),
            })
        }
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_lookup_list(
    lookup: *mut scandal_lookup,
    entries: *const scandal_entry,
    len: usize,
    err: *mut *mut scandal_error,
) -> bool {
    // SAFETY: The host lends the lookup exclusively, entries and optional error slot.
    unsafe {
        call(err, false, || {
            let lookup = get_mut(lookup);
            let State::Asking(Lookup::List(_, next)) = lookup.take() else {
                vortex_bail!("expected a listing question")
            };
            let entries = slice(entries, len)
                .iter()
                .map(|entry| entry.decode())
                .collect::<VortexResult<_>>()?;
            lookup.state = State::Asking(next(entries)?);
            Ok(true)
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_lookup_sizes(
    lookup: *mut scandal_lookup,
    sizes: *const scandal_size,
    len: usize,
    err: *mut *mut scandal_error,
) -> bool {
    // SAFETY: The host lends the lookup exclusively, sizes and optional error slot.
    unsafe {
        call(err, false, || {
            let lookup = get_mut(lookup);
            let State::Asking(Lookup::Sizes(paths, next)) = lookup.take() else {
                vortex_bail!("expected a sizes question")
            };
            vortex_ensure!(paths.len() == len, "expected one size per path");
            let sizes = slice(sizes, len)
                .iter()
                .map(|size| (size.present != 0).then_some(size.size))
                .collect();
            lookup.state = State::Asking(next(sizes)?);
            Ok(true)
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_lookup_load(
    lookup: *mut scandal_lookup,
    size: u64,
    resources: *const scandal_resources,
    err: *mut *mut scandal_error,
) -> *mut scandal_load {
    // SAFETY: The host lends the lookup exclusively, optional resources and error slot.
    unsafe {
        call(err, null_mut(), || {
            let lookup = get_mut(lookup);
            let question = lookup.take();
            let resources = resources.as_ref();
            let config = || resources.map(|r| r.config(&lookup.session)).transpose();
            let (paths, immutable, cell, next, config) = match question {
                State::Asking(Lookup::Whole(path, parse, next)) => {
                    let config = config()?;
                    let link = config.as_ref().map_or(LinkEstimate::LOCAL_DISK, |c| c.link);
                    (vec![path], false, parse(size, link)?, next, config)
                }
                State::Asking(Lookup::Read(paths, cell, next, immutable)) => {
                    (paths, immutable, cell, next, config()?)
                }
                _ => vortex_bail!("expected a load question"),
            };
            let objects = if let Some(r) = resources.filter(|r| r.objects_len != 0) {
                vortex_ensure!(r.objects_len == paths.len(), "expected one object per path");
                r.objects()
            } else {
                paths
                    .into_iter()
                    .map(|path| Object {
                        name: path.into_bytes(),
                        revision: if immutable {
                            b"immutable".to_vec()
                        } else {
                            vec![]
                        },
                    })
                    .collect()
            };
            let token = Arc::new(());
            let load =
                scandal_load::lookup(&lookup.session, &cell, config, &objects, Arc::clone(&token));
            lookup.state = State::Loading(token, next);
            Ok(owned(load))
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_lookup_loaded(
    lookup: *mut scandal_lookup,
    load: *mut scandal_load,
    err: *mut *mut scandal_error,
) -> bool {
    // SAFETY: The host returns ownership of the load, lending the lookup exclusively and an optional error slot.
    unsafe {
        call(err, false, || {
            let load = take(load);
            let lookup = get_mut(lookup);
            let State::Loading(token, next) = lookup.take() else {
                vortex_bail!("lookup has no load")
            };
            lookup.state = State::Asking(next(load.answer(&token)?)?);
            Ok(true)
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_lookup_table(lookup: *mut scandal_lookup) -> *mut scandal_table {
    // SAFETY: The host lends a live lookup exclusively.
    unsafe {
        guard(|| {
            let lookup = get(lookup);
            let State::Asking(Lookup::Ready(Answer::Table(table))) = &lookup.state else {
                return null_mut();
            };
            owned(scandal_table {
                session: lookup.session.clone(),
                table: Arc::clone(table),
            })
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_lookup_plan(lookup: *mut scandal_lookup) -> *mut scandal_plan {
    // SAFETY: The host lends a live lookup exclusively.
    unsafe {
        guard(|| {
            let lookup = get(lookup);
            let State::Asking(Lookup::Ready(Answer::Plan(plan))) = &lookup.state else {
                return null_mut();
            };
            owned(scandal_plan {
                session: lookup.session.clone(),
                plan: Arc::clone(plan),
            })
        })
    }
}
