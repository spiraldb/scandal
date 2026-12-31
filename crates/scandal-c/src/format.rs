//! Names and options of registered readers, and file recipes.
use std::path::Path;
use std::ptr::null_mut;
use std::sync::Arc;

use scandal::format::{Argument, FileFormat, Options, Source};
use scandal::plan::{Cell, Plan, Span};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure};
use vortex_session::VortexSession;

use crate::ffi::*;

pub type scandal_format = Arc<dyn FileFormat>;

pub struct scandal_file {
    pub session: VortexSession,
    pub cell: Cell<Arc<Plan>>,
}

pub struct scandal_source {
    name: String,
    pub source: Source,
}

impl scandal_source {
    fn extensions(&self) -> &[&str] {
        match &self.source {
            Source::File(f) => f.extensions(),
            Source::Table(_) => &[],
        }
    }

    pub(crate) unsafe fn bind(
        &self,
        options: *const scandal_option,
        len: usize,
    ) -> VortexResult<(Source, Options)> {
        let mut args = Options::new();
        // SAFETY: The caller lends the option array and its text for this call.
        unsafe {
            for item in slice(options, len) {
                let key = item.name.text()?;
                vortex_ensure!(
                    args.insert(key.to_owned(), item.value.text()?.to_owned())
                        .is_none(),
                    "duplicate option {key}"
                );
            }
        }
        Ok((self.source.bind(&args)?, args))
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_formats_named(
    formats: *const scandal_formats,
    name: scandal_bytes,
    err: *mut *mut scandal_error,
) -> *mut scandal_format {
    // SAFETY: The host lends the formats and name and supplies an optional error slot.
    unsafe {
        call(err, null_mut(), || {
            get(formats).named(name.text()?).map(owned)
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_formats_of(
    formats: *const scandal_formats,
    path: scandal_bytes,
) -> *mut scandal_format {
    // SAFETY: The host lends the formats and path for this call.
    unsafe {
        guard(|| {
            path.text()
                .ok()
                .and_then(|path| get(formats).of(Path::new(path)))
                .map_or(null_mut(), owned)
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_formats_max_alignment(formats: *const scandal_formats) -> usize {
    // SAFETY: The host lends a live formats handle.
    unsafe { guard(|| get(formats).max_alignment().into()) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_format_name(format: *const scandal_format) -> scandal_bytes {
    // SAFETY: The borrowed name lives in the format handle.
    unsafe { guard(|| get(format).name().into()) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_format_alignment(format: *const scandal_format) -> usize {
    // SAFETY: The host lends a live format handle.
    unsafe { guard(|| get(format).alignment().into()) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_format_trailer(format: *const scandal_format) -> bool {
    // SAFETY: The host lends a live format handle.
    unsafe { guard(|| get(format).trailer()) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_format_dense(format: *const scandal_format) -> bool {
    // SAFETY: The host lends a live format handle.
    unsafe { guard(|| get(format).dense()) }
}

#[unsafe(no_mangle)]
pub extern "C" fn scandal_span_first(
    object: u32,
    size: u64,
    files: usize,
    link: scandal_link,
) -> scandal_span {
    guard(|| Span::first(object, size, files, link.into()).into())
}

#[unsafe(no_mangle)]
pub extern "C" fn scandal_span_trailer(object: u32, size: u64) -> scandal_span {
    guard(|| Span::trailer(object, size).into())
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_format_open(
    format: *const scandal_format,
    session: *const scandal_session,
    first: scandal_span,
    err: *mut *mut scandal_error,
) -> *mut scandal_file {
    // SAFETY: The host lends both handles and the optional error slot.
    unsafe {
        call(err, null_mut(), || {
            let session = get(session);
            let cell = get(format).open(first.into(), session);
            Ok(owned(scandal_file {
                session: session.clone(),
                cell,
            }))
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_file_ready(plan: *const scandal_plan) -> *mut scandal_file {
    // SAFETY: The host lends the plan. The recipe keeps its own references.
    unsafe {
        guard(|| {
            let plan = get(plan);
            owned(scandal_file {
                session: plan.session.clone(),
                cell: Cell::ready(Arc::clone(&plan.plan)),
            })
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_formats_len(formats: *const scandal_formats) -> usize {
    // SAFETY: The host lends a validated set of formats.
    unsafe { guard(|| get(formats).all().count() + get(formats).tables().count()) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_formats_source(
    formats: *const scandal_formats,
    i: usize,
) -> *mut scandal_source {
    // SAFETY: The host lends a validated set and an in-range index.
    unsafe {
        guard(|| {
            let Ok(mut sources) = get(formats).functions() else {
                return null_mut();
            };
            let (name, source) = sources.swap_remove(i);
            owned(scandal_source { name, source })
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_formats_select(
    formats: *const scandal_formats,
    indices: *const usize,
    count: usize,
    err: *mut *mut scandal_error,
) -> *mut scandal_formats {
    // SAFETY: The host lends the set, count indices and the optional error slot.
    unsafe {
        call(err, null_mut(), || {
            get(formats).select(slice(indices, count)).map(owned)
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_source_name(source: *const scandal_source) -> scandal_bytes {
    // SAFETY: The host keeps the source alive while using its name.
    unsafe { guard(|| get(source).name.as_str().into()) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_source_is_table(source: *const scandal_source) -> bool {
    // SAFETY: The host lends a live source handle.
    unsafe { guard(|| matches!(get(source).source, Source::Table(_))) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_source_extensions_len(source: *const scandal_source) -> usize {
    // SAFETY: The host lends a live source handle.
    unsafe { guard(|| get(source).extensions().len()) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_source_extension(
    source: *const scandal_source,
    i: usize,
) -> scandal_bytes {
    // SAFETY: The host keeps the source alive while using its extension.
    unsafe { guard(|| get(source).extensions()[i].into()) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_source_options_len(source: *const scandal_source) -> usize {
    // SAFETY: The host lends a live source handle.
    unsafe { guard(|| get(source).source.options().len()) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_source_option(
    source: *const scandal_source,
    i: usize,
) -> scandal_option_spec {
    // SAFETY: The host keeps the source alive while using the option.
    unsafe {
        guard(|| {
            let spec = get(source).source.options()[i];
            scandal_option_spec {
                name: spec.name.into(),
                kind: match spec.kind {
                    Argument::String => SCANDAL_STRING,
                    Argument::Integer => SCANDAL_INTEGER,
                    Argument::Unsigned => SCANDAL_UNSIGNED,
                },
                required: spec.required,
            }
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_source_format(
    source: *const scandal_source,
    options: *const scandal_option,
    len: usize,
    err: *mut *mut scandal_error,
) -> *mut scandal_format {
    // SAFETY: The host lends the source, options and optional error slot.
    unsafe {
        call(err, null_mut(), || {
            let (Source::File(reader), _) = get(source).bind(options, len)? else {
                vortex_bail!("expected a file source")
            };
            Ok(owned(reader))
        })
    }
}
