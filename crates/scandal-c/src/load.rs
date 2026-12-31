//! Files and lookup answers use the same host-driven load protocol.
use std::ptr::null_mut;
use std::sync::Arc;

use scandal::link::Link;
use scandal::lookup::Value;
use scandal::plan::{Cell, Object, Plan};
use scandal::scan::{Config, LinkEstimate};
use scandal::seam::Load;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

use crate::ffi::*;

pub struct scandal_load {
    session: VortexSession,
    link: Option<Arc<Link>>,
    target: Target,
}

enum Target {
    File(Driver<Arc<Plan>>),
    Lookup(Arc<()>, Driver<Value>),
}

struct Driver<T> {
    load: Load<T>,
    done: Option<Arc<T>>,
}

impl<T: Send + Sync + 'static> Driver<T> {
    fn step(&mut self) -> VortexResult<scandal_progress> {
        if self.done.is_none() {
            self.done = self.load.step()?;
        }
        Ok(if self.done.is_some() {
            SCANDAL_DONE
        } else {
            SCANDAL_IDLE
        })
    }

    fn finish(self) -> VortexResult<Arc<T>> {
        self.done
            .ok_or_else(|| vortex_err!("load has not finished"))
    }
}

impl scandal_load {
    fn new<T: Send + Sync + 'static>(
        session: &VortexSession,
        cell: &Cell<T>,
        config: Option<Config>,
        objects: &[Object],
        target: impl FnOnce(Driver<T>) -> Target,
    ) -> Self {
        let (load, link) = if let Some(config) = config {
            let (bank, link) = config.resources();
            let wake = config.reader;
            let load = Load::with_bank(cell, session, objects, bank, move || wake()).with_link(
                config.store,
                Arc::clone(&link),
                config.clock,
                Default::default(),
            );
            (load, Some(link))
        } else {
            (Load::new(cell, session, objects), None)
        };
        Self {
            session: session.clone(),
            link,
            target: target(Driver { load, done: None }),
        }
    }

    pub(crate) fn lookup(
        session: &VortexSession,
        cell: &Cell<Value>,
        config: Option<Config>,
        objects: &[Object],
        token: Arc<()>,
    ) -> Self {
        Self::new(session, cell, config, objects, |driver| {
            Target::Lookup(token, driver)
        })
    }

    pub(crate) fn answer(self, token: &Arc<()>) -> VortexResult<Arc<Value>> {
        let Target::Lookup(id, driver) = self.target else {
            vortex_bail!("expected a lookup load")
        };
        vortex_ensure!(
            Arc::ptr_eq(&id, token),
            "load belongs to a different lookup"
        );
        driver.finish()
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_load_new(
    file: *const scandal_file,
    resources: *const scandal_resources,
    err: *mut *mut scandal_error,
) -> *mut scandal_load {
    // SAFETY: The host lends the file, optional resources and optional error slot.
    unsafe {
        call(err, null_mut(), || {
            let file = get(file);
            let config = resources
                .as_ref()
                .map(|r| r.config(&file.session))
                .transpose()?;
            let objects = resources.as_ref().map(|r| r.objects()).unwrap_or_default();
            Ok(owned(scandal_load::new(
                &file.session,
                &file.cell,
                config,
                &objects,
                Target::File,
            )))
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_load_supply(
    load: *mut scandal_load,
    span: scandal_span,
    buffer: *const scandal_buffer,
    err: *mut *mut scandal_error,
) -> bool {
    // SAFETY: Exclusive load, optional error slot and one buffer transfer under scandal.h.
    unsafe {
        call(err, false, || {
            let load = get_mut(load);
            let bytes = get(buffer).receive(&load.session, span.len as usize)?;
            match &mut load.target {
                Target::File(driver) => driver.load.supply(span.into(), bytes),
                Target::Lookup(_, driver) => driver.load.supply(span.into(), bytes),
            }
            Ok(true)
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_load_step(
    load: *mut scandal_load,
    err: *mut *mut scandal_error,
) -> scandal_progress {
    // SAFETY: The host lends the load exclusively and an optional error slot.
    unsafe {
        call(err, SCANDAL_ERROR, || match &mut get_mut(load).target {
            Target::File(driver) => driver.step(),
            Target::Lookup(_, driver) => driver.step(),
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_load_next_read(load: *mut scandal_load) -> *mut scandal_read {
    // SAFETY: The host lends the load exclusively. The read owns its session.
    unsafe {
        guard(|| {
            let load = get_mut(load);
            let next = match &mut load.target {
                Target::File(driver) => driver.load.next_read(),
                Target::Lookup(_, driver) => driver.load.next_read(),
            };
            next.map_or(null_mut(), |read| {
                owned(scandal_read {
                    read,
                    session: load.session.clone(),
                    clock: None,
                })
            })
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_load_link(load: *const scandal_load) -> scandal_link {
    // SAFETY: The host lends a live load.
    unsafe {
        guard(|| {
            get(load)
                .link
                .as_ref()
                .map_or(LinkEstimate::LOCAL_DISK, |link| link.estimate())
                .into()
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_load_finish(
    load: *mut scandal_load,
    err: *mut *mut scandal_error,
) -> *mut scandal_plan {
    // SAFETY: The host returns ownership of the load and lends an optional error slot.
    unsafe {
        call(err, null_mut(), || {
            let load = take(load);
            let Target::File(driver) = load.target else {
                vortex_bail!("expected a file load")
            };
            let plan = Arc::clone(driver.finish()?.as_ref());
            Ok(owned(scandal_plan {
                session: load.session,
                plan,
            }))
        })
    }
}
